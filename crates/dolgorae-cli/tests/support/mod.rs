//! Shared daemon harness, short-path failure-preserving temp dirs, and in-memory
//! fake ZCode bundle template for `dolgorae-cli` E2E tests.
#![allow(dead_code)] // each test binary uses a subset of these helpers

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub use dolgorae_spi::test_support::TestTempDir;
use serde_json::Value;

const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(20);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(10);
const STDERR_READ_BUF_SIZE: usize = 8192;

pub fn dolgorae_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_dolgorae"))
}

pub fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

pub fn make_python_wrapper(dir: &Path, name: &str, script_rel: &str) -> PathBuf {
    let script = workspace_root().join(script_rel);
    assert!(
        script.is_file(),
        "fake driver script missing: {}",
        script.display()
    );
    let wrapper = dir.join(name);
    let content = format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", script.display());
    fs::write(&wrapper, content).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod +x");
    wrapper
}

struct FakeZcodeTemplate {
    files: Vec<(PathBuf, Vec<u8>, u32)>,
}

impl FakeZcodeTemplate {
    fn get() -> &'static Self {
        static FAKE_ZCODE_TEMPLATE: OnceLock<FakeZcodeTemplate> = OnceLock::new();
        FAKE_ZCODE_TEMPLATE.get_or_init(|| {
            let staging = TestTempDir::new("zc-cli-tpl");
            let script =
                workspace_root().join("crates/drivers/driver-zcode-app/tests/make_fake_install.py");
            let made = Command::new("python3")
                .arg(&script)
                .arg(staging.path())
                .arg("fake-zcode-plan-key")
                .status()
                .expect("run make_fake_install.py");
            assert!(made.success(), "make_fake_install.py failed");

            let mut files = Vec::new();
            collect_template_files(staging.path(), staging.path(), &mut files);
            // Explicitly delete transient staging dir before OnceLock returns (0 /tmp residue).
            let _ = fs::remove_dir_all(staging.path());
            FakeZcodeTemplate { files }
        })
    }

    fn materialize_into(&self, bundle_parent: &Path, home: &Path) -> PathBuf {
        for (rel, bytes, mode) in &self.files {
            let dst = if let Ok(home_rel) = rel.strip_prefix("home") {
                home.join(home_rel)
            } else {
                bundle_parent.join(rel)
            };
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent).expect("create fake zcode parent dir");
            }
            fs::write(&dst, bytes).expect("write materialized fake zcode file");
            fs::set_permissions(&dst, fs::Permissions::from_mode(*mode))
                .expect("set materialized fake zcode file mode");
        }
        bundle_parent.join("ZCode.app")
    }
}

fn collect_template_files(base: &Path, dir: &Path, out: &mut Vec<(PathBuf, Vec<u8>, u32)>) {
    for entry in fs::read_dir(dir).expect("read template dir") {
        let entry = entry.expect("template dir entry");
        let path = entry.path();
        let meta = fs::metadata(&path).expect("template metadata");
        if meta.is_dir() {
            collect_template_files(base, &path, out);
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(base)
                .expect("relative path")
                .to_path_buf();
            let bytes = fs::read(&path).expect("read template file");
            let mode = meta.permissions().mode() & 0o777;
            out.push((rel, bytes, mode));
        }
    }
}

/// Materializes an isolated fake `ZCode.app` bundle in `bundle_dir` and installs its
/// fake Coding Plan login under `home/.zcode` using the in-memory `OnceLock` template.
pub fn make_fake_zcode(bundle_dir: &Path, home: &Path) -> PathBuf {
    FakeZcodeTemplate::get().materialize_into(bundle_dir, home)
}

pub fn run_cli_json_with_envs(
    home: &Path,
    sock: &Path,
    envs: &[(&str, &Path)],
    args: &[&str],
) -> Value {
    let mut cmd = Command::new(dolgorae_bin());
    cmd.env("HOME", home)
        .env("DOLGORAE_HOME", home)
        .env("DOLGORAE_SOCKET", sock)
        .arg("--home")
        .arg(home)
        .arg("--socket")
        .arg(sock)
        .arg("--json")
        .args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let out = cmd.output().expect("run dolgorae cli");
    assert!(
        out.status.success(),
        "cli {:?} failed ({:?}): stdout={} stderr={}",
        args,
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("cli stdout valid JSON")
}

pub fn run_cli_json(home: &Path, sock: &Path, args: &[&str]) -> Value {
    run_cli_json_with_envs(home, sock, &[], args)
}

fn probe_health_uds(sock: &Path) -> bool {
    let Ok(mut stream) = UnixStream::connect(sock) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(250)));
    let req = b"GET /v2/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    if stream.write_all(req).is_err() {
        return false;
    }
    let mut buf = [0u8; 256];
    let n = match stream.read(&mut buf) {
        Ok(n) if n > 0 => n,
        _ => return false,
    };
    let head = String::from_utf8_lossy(&buf[..n]);
    head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200")
}

fn read_log_contents(path: &Path) -> String {
    fs::read(path)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default()
}

/// Supervised `dolgorae serve` subprocess with continuous background `stderr` draining
/// into `<home>/daemon-stderr.log` and bounded `/v2/health` UDS readiness polling.
pub struct DaemonHarness {
    child: Option<Child>,
    stderr_thread: Option<JoinHandle<()>>,
    stderr_log: PathBuf,
    socket_path: PathBuf,
}

impl DaemonHarness {
    pub fn spawn(home: &Path, sock: &Path, envs: &[(&str, &Path)]) -> Self {
        Self::spawn_with_timeout(home, sock, envs, HEALTH_TIMEOUT)
    }

    pub fn spawn_with_timeout(
        home: &Path,
        sock: &Path,
        envs: &[(&str, &Path)],
        timeout: Duration,
    ) -> Self {
        fs::create_dir_all(home).expect("create daemon home dir");
        let stderr_log = home.join("daemon-stderr.log");
        let mut log_file = File::create(&stderr_log).expect("create daemon-stderr.log");

        let mut cmd = Command::new(dolgorae_bin());
        // A hook of the user must not report a test turn to the terminal session of the test run.
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("HERDR_") {
                cmd.env_remove(key);
            }
        }
        cmd.env("HOME", home)
            .env("DOLGORAE_HOME", home)
            .env("DOLGORAE_SOCKET", sock)
            // An inherited value would replace the fake, or the signed app, with another program.
            .env_remove(driver_zcode_app::BIN_ENV)
            .arg("--home")
            .arg(home)
            .arg("--socket")
            .arg(sock)
            .arg("serve")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }

        let mut child = cmd.spawn().expect("spawn dolgorae serve");
        let mut stderr = child.stderr.take().expect("piped daemon stderr");
        let stderr_thread = std::thread::Builder::new()
            .name("daemon-stderr-drainer".to_owned())
            .spawn(move || {
                let mut buf = [0u8; STDERR_READ_BUF_SIZE];
                loop {
                    match stderr.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            let _ = log_file.write_all(&buf[..n]);
                            let _ = log_file.flush();
                        }
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
                let _ = log_file.flush();
            })
            .expect("spawn daemon stderr drainer");

        let mut harness = Self {
            child: Some(child),
            stderr_thread: Some(stderr_thread),
            stderr_log,
            socket_path: sock.to_path_buf(),
        };

        let start = Instant::now();
        loop {
            if let Some(status) = harness
                .child
                .as_mut()
                .expect("child")
                .try_wait()
                .expect("try_wait daemon")
            {
                harness.join_stderr();
                let logs = read_log_contents(&harness.stderr_log);
                panic!(
                    "dolgorae serve exited prematurely ({status}) before /v2/health became ready at {}; daemon-stderr.log:\n{logs}",
                    harness.socket_path.display()
                );
            }
            if harness.socket_path.exists() && probe_health_uds(&harness.socket_path) {
                return harness;
            }
            if start.elapsed() >= timeout {
                let _ = harness.child.as_mut().expect("child").kill();
                let _ = harness.child.as_mut().expect("child").wait();
                harness.join_stderr();
                let logs = read_log_contents(&harness.stderr_log);
                panic!(
                    "dolgorae serve did not pass /v2/health at {} within {timeout:?}; daemon-stderr.log:\n{logs}",
                    harness.socket_path.display()
                );
            }
            std::thread::sleep(HEALTH_POLL_INTERVAL);
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.as_ref().expect("child alive").id()
    }

    pub fn stderr_log(&self) -> &Path {
        &self.stderr_log
    }

    fn join_stderr(&mut self) {
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
    }

    pub fn stop_sigterm(mut self) -> std::process::ExitStatus {
        let pid = self.pid().to_string();
        let status = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("send SIGTERM");
        assert!(status.success(), "kill -TERM {pid} failed: {status:?}");
        let mut child = self.child.take().expect("child");
        let exit = wait_child_exit(&mut child, Duration::from_secs(5));
        self.join_stderr();
        exit
    }
}

fn wait_child_exit(child: &mut Child, timeout: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            return child.wait().expect("wait after kill");
        }
        std::thread::sleep(HEALTH_POLL_INTERVAL);
    }
}

impl Drop for DaemonHarness {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.join_stderr();
    }
}
