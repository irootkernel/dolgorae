//! Child environment, binary identity, and private files of real child processes.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use dolgorae_driver_runtime::{DENIED_API_KEY_ENV_VARS, sha256_file};
use dolgorae_spi::{AgentDriver, DriverBinaryIdentity, SettingEvidence};
use driver_zcode_app::{ZcodeAppDriver, ZcodeInstall};
use serde_json::{Value, json};
use support::{CANARY, FakeInstall, Live, answer_text, resume_spec, session_spec, test_file};

const SEEDED: &str = "DG_ZCODE_ENV_SEEDED";
const INHERITED_CONTEXT: &str = r#"{"v":1,"refs":["aq:daemon:poison:inherited"]}"#;

/// Variables that no ZCode process may receive (`ADR-005` Decision 8), besides the shared list.
const ZCODE_DENIED: [&str; 11] = [
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "OPENAI_BASE_URL",
    "GOOGLE_GENERATIVE_AI_API_KEY",
    "AI_GATEWAY_API_KEY",
    "VERCEL_OIDC_TOKEN",
    "NODE_OPTIONS",
    "ZCODE_RUNTIME_ENV",
    "ZAI_OAUTH_ORIGIN",
    "BIGMODEL_API_BASE_URL",
    "GLM_CUSTOM",
];
/// Variables that the driver sets itself or must keep away from ZCode, whoever else sets them.
const SEEDED_FOR_THE_DRIVER: [&str; 7] = [
    "ZCODE_BUILTIN_PROVIDER_CONFIG_FILE",
    "ZCODE_PERSONAL_PROVIDER_CONFIG_FILE",
    "ELECTRON_RUN_AS_NODE",
    "HOME",
    "AQUARIUM_CONTEXT",
    "DOLGORAE_LEAK",
    "DOLGORAE_ACTOR_TOKEN",
];
/// Variables that must survive.
const KEPT: [(&str, &str); 3] = [
    ("DG_ZCODE_SENTINEL", "kept"),
    ("HTTPS_PROXY", "http://proxy.invalid:1"),
    ("DOTENV_KEY", "kept"),
];

fn denied_keys() -> impl Iterator<Item = &'static str> {
    DENIED_API_KEY_ENV_VARS.iter().copied().chain(ZCODE_DENIED)
}

/// Runs the named test again in a process whose environment is poisoned. Returns `false` in the
/// original process, after the poisoned one has passed.
fn run_in_poisoned_process(test: &str) -> bool {
    if std::env::var_os(SEEDED).is_some() {
        return true;
    }
    let output = Command::new(std::env::current_exe().expect("current_exe"))
        .args(["--exact", test, "--nocapture"])
        .env(SEEDED, "1")
        .envs(denied_keys().map(|key| (key, "poison-inherited")))
        // The driver sets these itself, so an inherited value must lose.
        .env("ZCODE_BUILTIN_PROVIDER_CONFIG_FILE", "/poison/builtin.json")
        .env(
            "ZCODE_PERSONAL_PROVIDER_CONFIG_FILE",
            "/poison/personal.json",
        )
        .env("ELECTRON_RUN_AS_NODE", "0")
        .env("AQUARIUM_CONTEXT", INHERITED_CONTEXT)
        .env("DOLGORAE_ACTOR_TOKEN", "poison-actor-token")
        .envs(KEPT)
        .output()
        .expect("run the poisoned process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "poisoned run failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

#[tokio::test]
async fn child_processes_get_a_clean_environment() {
    if !run_in_poisoned_process("child_processes_get_a_clean_environment") {
        return;
    }
    let fake = FakeInstall::new();
    fake.store_key("enc:v2:os:stored");
    let seeded: Vec<&str> = denied_keys()
        .chain(SEEDED_FOR_THE_DRIVER)
        .chain(KEPT.map(|(key, _)| key))
        .chain(["PATH"])
        .collect();
    fake.configure(json!({
        "helper": {"key": CANARY}, "expected_key": CANARY, "record_env": seeded,
    }));
    let driver = fake.driver();
    assert!(driver.probe().await.expect("probe").available);

    let context = r#"{"v":1,"refs":["aq:dolgorae:session:s1"]}"#;
    let mut env: BTreeMap<String, String> = denied_keys()
        .chain(SEEDED_FOR_THE_DRIVER)
        .map(|key| (key.to_owned(), "poison-session".to_owned()))
        .collect();
    env.insert("AQUARIUM_CONTEXT".into(), context.into());
    let mut spec = session_spec(fake.workspace());
    spec.env = env.clone();
    let mut live = Live::start(&driver, spec).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    live.close().await;

    let mut spec = resume_spec("session-1", fake.workspace());
    spec.env = env;
    Live::resume(&driver, spec).await.close().await;
    Live::resume(&driver, resume_spec("session-1", fake.workspace()))
        .await
        .close()
        .await;

    let starts = fake.records_of("start");
    let is_probe = |record: &&Value| record["argv"][1] == "--version";
    assert_eq!(starts.iter().filter(is_probe).count(), 1);
    let home = fake.home();
    for start in &starts {
        let env = &start["env"];
        for key in denied_keys().chain(["DOLGORAE_LEAK", "DOLGORAE_ACTOR_TOKEN"]) {
            assert!(env[key].is_null(), "{key} reached {}", start["argv"]);
        }
        for (key, value) in env.as_object().unwrap() {
            let poisoned = value.as_str().unwrap().contains("poison");
            assert!(!poisoned, "{key} has a value that the driver must replace");
        }
        for (key, value) in KEPT {
            assert_eq!(env[key], value, "{key}");
        }
        assert_eq!(env["ELECTRON_RUN_AS_NODE"], "1");
        assert_eq!(env["HOME"], home.to_str().unwrap());
        assert!(env["PATH"].is_string());
    }

    // Only a session process gets the correlation context, and only the one it was given.
    let contexts: Vec<&Value> = starts
        .iter()
        .map(|start| &start["env"]["AQUARIUM_CONTEXT"])
        .collect();
    assert_eq!(
        contexts,
        [&Value::Null, &json!(context), &json!(context), &Value::Null]
    );

    // The helper sees three variables; the rest is what /bin/sh and Python add by themselves.
    let helpers = fake.records_of("helper");
    assert_eq!(helpers.len(), 3);
    for helper in helpers {
        let mut names: Vec<&str> = helper["names"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap())
            .collect();
        names.retain(|name| {
            ![
                "PWD",
                "OLDPWD",
                "SHLVL",
                "_",
                "LC_CTYPE",
                "__CF_USER_TEXT_ENCODING",
            ]
            .contains(name)
        });
        assert_eq!(names, ["ELECTRON_RUN_AS_NODE", "HOME", "PATH"]);
    }
}

fn reported_identity(live: &Live) -> DriverBinaryIdentity {
    let setting = live.session.effective_settings().driver_binary;
    assert_eq!(setting.evidence, SettingEvidence::DolgoraeEnforced);
    setting.value.expect("driver_binary")
}

fn version_probes(fake: &FakeInstall) -> usize {
    fake.records_of("start")
        .iter()
        .filter(|start| start["argv"].to_string().contains("--version"))
        .count()
}

#[tokio::test]
async fn binary_identity_is_the_app_server_script_and_is_checked_again_after_an_update() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let script = fake.bundle().join("Contents/Resources/glm/zcode.cjs");

    assert_eq!(
        driver.probe().await.expect("probe").cli_version.as_deref(),
        Some("0.18.4-fake")
    );
    let live = Live::start(&driver, session_spec(fake.workspace())).await;
    let before = reported_identity(&live);
    live.close().await;
    assert_eq!(before.path.as_deref(), script.to_str());
    assert_eq!(before.sha256, Some(sha256_file(&script).unwrap()));
    assert_eq!(before.version.as_deref(), Some("0.18.4-fake"));
    assert!(!before.qualified);
    assert_eq!(version_probes(&fake), 1, "the start reuses the probe");

    fs::write(&script, "// updated\n").expect("update zcode.cjs");
    fake.configure(json!({"version": "0.19.0"}));
    let live = Live::start(&driver, session_spec(fake.workspace())).await;
    let after = reported_identity(&live);
    live.close().await;
    assert_ne!(after.sha256, before.sha256);
    assert_eq!(after.version.as_deref(), Some("0.19.0"));
    assert_eq!(version_probes(&fake), 2);
}

#[tokio::test]
async fn bin_override_replaces_only_the_launched_command() {
    let fake = FakeInstall::new();
    fake.store_key("enc:v2:os:stored");
    fake.configure(json!({"helper": {"key": CANARY}}));
    let bin = test_file("fake_zcode_app.py");
    let driver = ZcodeAppDriver::with_install(ZcodeInstall {
        bin: Some(bin.clone()),
        ..fake.install()
    })
    .accept_unsigned_bundle();
    let mut spec = session_spec(fake.workspace());
    spec.env.insert(
        "FAKE_ZCODE_CONFIG".into(),
        fake.config_path().to_str().unwrap().into(),
    );
    let mut live = Live::start(&driver, spec).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    let identity = reported_identity(&live);
    live.close().await;

    assert_eq!(identity.path.as_deref(), bin.to_str());
    assert_eq!(identity.sha256, Some(sha256_file(&bin).unwrap()));
    let starts = fake.records_of("start");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0]["argv"], json!(["app-server", "--stdio"]));
    assert_eq!(fake.records_of("helper").len(), 1, "the bundle decrypts");
}

/// The daemon and the session run in different directories, so a relative `PATH` entry must not
/// decide twice which program `DOLGORAE_ZCODE_BIN` means.
#[tokio::test]
async fn bin_found_through_a_relative_path_is_the_same_program_for_probe_and_session() {
    const TEST: &str =
        "bin_found_through_a_relative_path_is_the_same_program_for_probe_and_session";
    const DIRECTORY: &str = "DG_ZCODE_RELATIVE_PATH_TEST";
    let Some(daemon_directory) = std::env::var_os(DIRECTORY).map(PathBuf::from) else {
        let fixture = FakeInstall::new();
        let path = std::env::var("PATH").expect("PATH");
        let output = Command::new(std::env::current_exe().expect("current_exe"))
            .args(["--exact", TEST, "--nocapture"])
            .env(DIRECTORY, fixture.home())
            .env("PATH", format!("bin:{path}"))
            .current_dir(fixture.home())
            .output()
            .expect("run in the daemon directory");
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    let fake = FakeInstall::new();
    let install_program = |directory: &Path, text: String| {
        let program = directory.join("bin/zcode");
        fs::create_dir_all(program.parent().unwrap()).expect("bin directory");
        fs::write(&program, text).expect("write program");
        fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).expect("chmod");
        program
    };
    let bin = test_file("fake_zcode_app.py");
    let genuine = install_program(
        &daemon_directory,
        format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", bin.display()),
    );
    let marker = fake.workspace().join("impostor-ran");
    install_program(
        &fake.workspace(),
        format!("#!/bin/sh\ntouch '{}'\n", marker.display()),
    );

    let driver = ZcodeAppDriver::with_install(ZcodeInstall {
        bin: Some("zcode".into()),
        ..fake.install()
    })
    .accept_unsigned_bundle();
    assert!(driver.probe().await.expect("probe").available);
    let mut live = Live::start(&driver, session_spec(fake.workspace())).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    let identity = reported_identity(&live);
    live.close().await;
    assert!(!marker.exists(), "the program of the workspace ran");
    let genuine = fs::canonicalize(genuine).expect("canonical program");
    assert_eq!(identity.path.as_deref(), genuine.to_str());
}

#[tokio::test]
async fn probe_reports_an_unusable_installation_without_failing() {
    let fake = FakeInstall::new();
    let cases = [
        ZcodeInstall {
            bin: Some("/nonexistent/zcode".into()),
            ..fake.install()
        },
        ZcodeInstall {
            app_bundle: Some("/nonexistent/ZCode.app".into()),
            ..fake.install()
        },
    ];
    for install in cases {
        let caps = ZcodeAppDriver::with_install(install)
            .probe()
            .await
            .expect("probe");
        assert!(!caps.available);
        let reason = caps.unavailable_reason.expect("reason");
        assert!(reason.contains("/nonexistent/"), "{reason}");
    }
    assert!(fake.records().is_empty());

    fake.configure(json!({"version": "usage: zcode"}));
    let caps = fake.driver().probe().await.expect("probe");
    assert!(!caps.available, "a version is required");
}

#[tokio::test]
async fn provider_files_are_private_and_live_as_long_as_the_process() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let directory = |index: usize| {
        let files = fake.records_of("provider_files").swap_remove(index);
        assert_eq!(files["names"], json!(["builtin.json", "personal.json"]));
        files["directory"].as_str().unwrap().to_owned()
    };

    let live = Live::start(&driver, session_spec(fake.workspace())).await;
    let closed = directory(0);
    let mode = fs::metadata(&closed)
        .expect("directory")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o700);
    live.close().await;
    assert!(!Path::new(&closed).exists(), "kept after close");

    drop(Live::start(&driver, session_spec(fake.workspace())).await);
    assert!(!Path::new(&directory(1)).exists(), "kept after drop");

    let failed = driver
        .resume_session(resume_spec("missing", fake.workspace()))
        .await;
    assert!(failed.is_err());
    assert!(!Path::new(&directory(2)).exists(), "kept after a failure");
}
