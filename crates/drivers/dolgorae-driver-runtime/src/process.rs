//! Process-group (`PGID`) supervision, graceful teardown, exit proof recording,
//! stderr tailing, and a single shared background reaper thread (`DF-V2-001`).

use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, mpsc};
use std::time::{Duration, Instant};

use dolgorae_spi::DriverError;
pub use dolgorae_spi::{ExitProof, LeaderExitStatus, PgidEmptyStatus};
use tokio::io::AsyncRead;
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::OnceCell;
use tokio::task::JoinHandle;

use crate::framing::{DEFAULT_MAX_LINE_BYTES, NdjsonReader};

/// Default grace period used by `Drop` teardown before escalating to `SIGKILL`.
pub const DEFAULT_DROP_GRACE: Duration = Duration::from_millis(300);

const KILL_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const PGID_SETTLE_TIMEOUT: Duration = Duration::from_millis(300);
const PGID_POLL_INTERVAL: Duration = Duration::from_millis(15);
const REAPER_TICK: Duration = Duration::from_millis(25);

/// Recorded teardown proof for the supervised process group (spec §14.2).
pub type RecordedExitProof = ExitProof;

fn leader_exit_from_status(status: ExitStatus) -> LeaderExitStatus {
    if let Some(code) = status.code() {
        LeaderExitStatus::Code { code }
    } else if let Some(signal) = status.signal() {
        LeaderExitStatus::Signal { signal }
    } else {
        LeaderExitStatus::Unknown
    }
}

/// Captured standard I/O pipes of a spawned process-group child.
pub struct ChildStdio {
    pub stdin: ChildStdin,
    pub stdout: ChildStdout,
    pub stderr: Option<ChildStderr>,
}

/// Supervised subprocess running in its own process group (`process_group(0)`).
pub struct SupervisedProcess {
    pgid: Option<u32>,
    child: StdMutex<Option<Child>>,
    closed: AtomicBool,
    exit_proof: OnceCell<RecordedExitProof>,
    drop_grace: Duration,
}

/// Spawns `cmd` in `process_group(0)` with piped stdin, stdout, and stderr.
pub fn spawn_process_group(
    cmd: &mut Command,
) -> Result<(SupervisedProcess, ChildStdio), DriverError> {
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);

    let prog = cmd.as_std().get_program().to_string_lossy().into_owned();
    let cwd_ctx = cmd
        .as_std()
        .get_current_dir()
        .map(|d| format!(" (cwd '{}')", d.display()))
        .unwrap_or_default();
    let mut child = cmd
        .spawn()
        .map_err(|e| DriverError::Unavailable(format!("spawn '{prog}'{cwd_ctx}: {e}")))?;
    let pgid = child.id();

    let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        let _ = enqueue_reap(pgid, Some(child), DEFAULT_DROP_GRACE);
        return Err(DriverError::Protocol("missing child stdio".into()));
    };
    let stderr = child.stderr.take();

    Ok((
        SupervisedProcess {
            pgid,
            child: StdMutex::new(Some(child)),
            closed: AtomicBool::new(false),
            exit_proof: OnceCell::new(),
            drop_grace: DEFAULT_DROP_GRACE,
        },
        ChildStdio {
            stdin,
            stdout,
            stderr,
        },
    ))
}

/// Awaits background driver tasks up to `timeout` each, aborting stragglers.
pub async fn join_or_abort_tasks(tasks: &mut Vec<JoinHandle<()>>, timeout: Duration) {
    for h in tasks.drain(..) {
        let ah = h.abort_handle();
        if tokio::time::timeout(timeout, h).await.is_err() {
            ah.abort();
        }
    }
}

/// Captures the last non-empty stderr line from a driver child process.
#[derive(Clone, Default)]
pub struct StderrTail {
    last: Arc<StdMutex<Option<String>>>,
}

impl StderrTail {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn last_line(&self) -> Option<String> {
        self.last.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Spawns a bounded line reader draining `stderr` and recording the last non-empty line.
    pub fn spawn_drain(&self, stderr: ChildStderr, driver_id: &'static str) -> JoinHandle<()> {
        let slot = Arc::clone(&self.last);
        tokio::spawn(async move {
            drain_stderr_stream(stderr, &slot, driver_id, DEFAULT_MAX_LINE_BYTES).await;
        })
    }
}

async fn drain_stderr_stream<R: AsyncRead + Unpin>(
    stderr: R,
    slot: &Arc<StdMutex<Option<String>>>,
    driver_id: &'static str,
    max_line_bytes: usize,
) {
    let mut reader = NdjsonReader::with_max_line_bytes(stderr, max_line_bytes);
    loop {
        match reader.next_line().await {
            Ok(Some(line)) => {
                let t = line.trim();
                if !t.is_empty() {
                    tracing::debug!(driver = driver_id, stderr = t, "driver stderr");
                    *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(t.to_owned());
                }
            }
            Ok(None) => break,
            Err(DriverError::Protocol(msg)) => {
                tracing::warn!(
                    driver = driver_id,
                    error = %msg,
                    "stderr framing error; skipping line"
                );
            }
            Err(err) => {
                tracing::debug!(driver = driver_id, error = %err, "stderr read ended");
                break;
            }
        }
    }
}

/// Cancellation guard ensuring `(pgid, child)` is handed to the shared background
/// reaper thread if `shutdown()` is cancelled mid-grace.
struct ShutdownCancelGuard {
    pgid: Option<u32>,
    child: Option<Child>,
    reap_grace: Duration,
    armed: bool,
}

impl Drop for ShutdownCancelGuard {
    fn drop(&mut self) {
        if self.armed && (self.pgid.is_some() || self.child.is_some()) {
            let _ = enqueue_reap(self.pgid, self.child.take(), self.reap_grace);
        }
    }
}

impl SupervisedProcess {
    pub fn pgid(&self) -> Option<u32> {
        self.pgid
    }

    pub fn exit_proof(&self) -> Option<RecordedExitProof> {
        self.exit_proof.get().copied()
    }

    /// Gracefully shuts down the PGID (`SIGTERM` -> `grace` -> `SIGKILL`),
    /// checks whether the PGID is empty, and caches [`RecordedExitProof`].
    ///
    /// Concurrent callers share the exact same `RecordedExitProof` via
    /// [`OnceCell`], and cancelling this future mid-grace hands `(pgid, child)`
    /// to the shared background reaper thread.
    pub async fn shutdown(&self, grace: Duration) -> RecordedExitProof {
        *self
            .exit_proof
            .get_or_init(|| async {
                self.closed.store(true, Ordering::SeqCst);
                let child = self.child.lock().unwrap_or_else(|e| e.into_inner()).take();
                let mut guard = ShutdownCancelGuard {
                    pgid: self.pgid,
                    child,
                    reap_grace: self.drop_grace,
                    armed: true,
                };
                let proof = terminate_pgid_async(&mut guard, grace).await;
                guard.armed = false;
                proof
            })
            .await
    }
}

impl Drop for SupervisedProcess {
    fn drop(&mut self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let child = self.child.lock().unwrap_or_else(|e| e.into_inner()).take();
        if self.pgid.is_some() || child.is_some() {
            let _ = enqueue_reap(self.pgid, child, self.drop_grace);
        }
    }
}

fn kill_cmd(sig: &str, pgid: u32, capture_stderr: bool) -> std::process::Command {
    let mut c = std::process::Command::new("/bin/kill");
    c.env("LC_ALL", "C")
        .args([sig, "--", &format!("-{pgid}")])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(if capture_stderr {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    c
}

fn interpret_probe(output: std::io::Result<std::process::Output>) -> PgidEmptyStatus {
    match output {
        Ok(out) if out.status.success() => PgidEmptyStatus::NotEmpty,
        Ok(out) => {
            if String::from_utf8_lossy(&out.stderr)
                .to_ascii_lowercase()
                .contains("no such process")
            {
                PgidEmptyStatus::Empty
            } else {
                PgidEmptyStatus::Unknown
            }
        }
        Err(_) => PgidEmptyStatus::Unknown,
    }
}

async fn check_pgid_empty_async(pgid: u32) -> PgidEmptyStatus {
    interpret_probe(Command::from(kill_cmd("-0", pgid, true)).output().await)
}

async fn poll_pgid_until_empty<Fut: Future<Output = PgidEmptyStatus>>(
    mut probe: impl FnMut() -> Fut,
) -> PgidEmptyStatus {
    let deadline = Instant::now() + PGID_SETTLE_TIMEOUT;
    loop {
        let status = probe().await;
        let rem = deadline.saturating_duration_since(Instant::now());
        if status == PgidEmptyStatus::Empty || rem.is_zero() {
            return status;
        }
        tokio::time::sleep(PGID_POLL_INTERVAL.min(rem)).await;
    }
}

async fn terminate_pgid_async(
    guard: &mut ShutdownCancelGuard,
    grace: Duration,
) -> RecordedExitProof {
    let pgid = guard.pgid;
    if let Some(id) = pgid {
        let _ = Command::from(kill_cmd("-TERM", id, false)).status().await;
    }
    let mut escalated = false;
    let leader_exit = if let Some(ref mut proc) = guard.child {
        match tokio::time::timeout(grace, proc.wait()).await {
            Ok(Ok(status)) => {
                guard.child = None;
                leader_exit_from_status(status)
            }
            Ok(Err(_)) => {
                guard.child = None;
                LeaderExitStatus::Unknown
            }
            Err(_) => {
                escalated = true;
                if let Some(id) = pgid {
                    let _ = Command::from(kill_cmd("-KILL", id, false)).status().await;
                }
                let _ = proc.start_kill();
                match tokio::time::timeout(KILL_WAIT_TIMEOUT, proc.wait()).await {
                    Ok(Ok(status)) => {
                        guard.child = None;
                        leader_exit_from_status(status)
                    }
                    _ => LeaderExitStatus::Unknown,
                }
            }
        }
    } else {
        if let Some(id) = pgid {
            tokio::time::sleep(grace).await;
            let _ = Command::from(kill_cmd("-KILL", id, false)).status().await;
            escalated = true;
        }
        LeaderExitStatus::Unknown
    };

    let pgid_empty = match pgid {
        Some(id) => {
            let st = poll_pgid_until_empty(|| check_pgid_empty_async(id)).await;
            if st == PgidEmptyStatus::NotEmpty && !escalated {
                let _ = Command::from(kill_cmd("-KILL", id, false)).status().await;
                poll_pgid_until_empty(|| check_pgid_empty_async(id)).await
            } else {
                st
            }
        }
        None => PgidEmptyStatus::Unknown,
    };

    RecordedExitProof {
        pgid,
        leader_exit,
        pgid_empty,
    }
}

struct ReapJob {
    pgid: Option<u32>,
    child: Option<Child>,
    grace: Duration,
}

struct ActiveReapJob {
    pgid: Option<u32>,
    child: Option<Child>,
    escalated: bool,
    deadline: Instant,
}

static REAPER_TX: OnceLock<mpsc::Sender<ReapJob>> = OnceLock::new();

fn enqueue_reap(pgid: Option<u32>, child: Option<Child>, grace: Duration) -> bool {
    let tx = REAPER_TX.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<ReapJob>();
        if let Err(err) = std::thread::Builder::new()
            .name("dolgorae-driver-reaper".into())
            .spawn(move || run_reaper_loop(rx))
        {
            tracing::warn!(error = %err, "failed to spawn shared driver reaper thread");
        }
        tx
    });
    tx.send(ReapJob { pgid, child, grace }).is_ok()
}

fn activate_reap(job: ReapJob) -> ActiveReapJob {
    if let Some(id) = job.pgid {
        let _ = kill_cmd("-TERM", id, false).status();
    }
    ActiveReapJob {
        pgid: job.pgid,
        child: job.child,
        escalated: false,
        deadline: Instant::now() + job.grace,
    }
}

fn run_reaper_loop(rx: mpsc::Receiver<ReapJob>) {
    let mut active: Vec<ActiveReapJob> = Vec::new();
    loop {
        if active.is_empty() {
            let Ok(job) = rx.recv() else { return };
            active.push(activate_reap(job));
        } else if let Ok(job) = rx.recv_timeout(REAPER_TICK) {
            active.push(activate_reap(job));
        }
        while let Ok(job) = rx.try_recv() {
            active.push(activate_reap(job));
        }
        let now = Instant::now();
        active.retain_mut(|job| {
            if let Some(ref mut proc) = job.child
                && matches!(proc.try_wait(), Ok(Some(_)))
            {
                job.child = None;
            }
            let pgid_gone = job.pgid.is_none_or(|id| {
                interpret_probe(kill_cmd("-0", id, true).output()) != PgidEmptyStatus::NotEmpty
            });
            if job.child.is_none() && pgid_gone {
                return false;
            }
            if now < job.deadline {
                return true;
            }
            if !job.escalated {
                if let Some(id) = job.pgid {
                    let _ = kill_cmd("-KILL", id, false).status();
                }
                if let Some(ref mut proc) = job.child {
                    let _ = proc.start_kill();
                }
                job.escalated = true;
                job.deadline = Instant::now() + KILL_WAIT_TIMEOUT;
                true
            } else {
                false
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, BufReader};

    fn is_pid_alive(pid: u32) -> bool {
        std::process::Command::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    }

    #[tokio::test]
    async fn shutdown_reaps_grandchild_and_records_exit_proof() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "sleep 60 & echo $!; wait"]);
        let (proc, stdio) = spawn_process_group(&mut cmd).expect("spawn");
        assert!(proc.pgid().is_some());
        assert!(proc.exit_proof().is_none());

        let mut lines = BufReader::new(stdio.stdout).lines();
        let gc_line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .expect("read timeout")
            .expect("read ok")
            .expect("pid line");
        let gc_pid: u32 = gc_line.trim().parse().expect("valid pid");
        assert!(is_pid_alive(gc_pid), "grandchild should be alive");

        let proof = proc.shutdown(Duration::from_millis(400)).await;
        assert_eq!(proof.pgid, proc.pgid());
        assert_ne!(proof.leader_exit, LeaderExitStatus::Unknown);
        assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
        assert_eq!(proc.exit_proof(), Some(proof));
        assert!(!is_pid_alive(gc_pid), "grandchild must be reaped");
        assert_eq!(proc.shutdown(Duration::from_millis(100)).await, proof);
    }

    #[tokio::test]
    async fn shutdown_escalates_sigkill_for_sigterm_ignoring_child() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "trap '' TERM; echo ready; sleep 60"]);
        let (proc, stdio) = spawn_process_group(&mut cmd).expect("spawn");

        let mut lines = BufReader::new(stdio.stdout).lines();
        let ready = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .expect("ready timeout")
            .expect("ready io")
            .expect("ready line");
        assert_eq!(ready.trim(), "ready");

        let proof = proc.shutdown(Duration::from_millis(150)).await;
        assert_eq!(proof.leader_exit, LeaderExitStatus::Signal { signal: 9 });
        assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
    }

    #[tokio::test]
    async fn concurrent_shutdown_calls_share_exact_exit_proof() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "trap '' TERM; echo ready; sleep 60"]);
        let (proc, stdio) = spawn_process_group(&mut cmd).expect("spawn");
        let proc = Arc::new(proc);

        let mut lines = BufReader::new(stdio.stdout).lines();
        let _ = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .expect("ready timeout");

        let (p1, p2) = tokio::join!(
            proc.shutdown(Duration::from_millis(150)),
            proc.shutdown(Duration::from_millis(150)),
        );
        assert_eq!(p1, p2);
        assert_eq!(p1.leader_exit, LeaderExitStatus::Signal { signal: 9 });
        assert_eq!(p1.pgid_empty, PgidEmptyStatus::Empty);
        assert_eq!(proc.exit_proof(), Some(p1));
    }

    #[tokio::test]
    async fn cancelled_shutdown_mid_grace_hands_off_to_shared_reaper() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "trap '' TERM; echo ready; sleep 60"]);
        let (proc, stdio) = spawn_process_group(&mut cmd).expect("spawn");
        let proc = Arc::new(proc);
        let pid = proc.pgid().expect("pgid");

        let mut lines = BufReader::new(stdio.stdout).lines();
        let _ = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .expect("ready timeout");
        assert!(is_pid_alive(pid));

        // Start a shutdown with a long grace period and cancel it mid-grace.
        let p_clone = Arc::clone(&proc);
        let handle = tokio::spawn(async move { p_clone.shutdown(Duration::from_secs(5)).await });
        tokio::time::sleep(Duration::from_millis(80)).await;
        handle.abort();
        let _ = handle.await;

        // Guard must have handed the child to the shared reaper thread (300ms drop grace).
        let mut reaped = false;
        for _ in 0..40 {
            if !is_pid_alive(pid) {
                reaped = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            reaped,
            "cancelled shutdown must hand child/PGID to shared reaper"
        );
    }

    #[tokio::test]
    async fn drop_hands_unclosed_process_to_shared_reaper_thread() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "sleep 60 & echo $!; wait"]);
        let (proc, stdio) = spawn_process_group(&mut cmd).expect("spawn");
        let leader_pid = proc.pgid().expect("pgid");

        let mut lines = BufReader::new(stdio.stdout).lines();
        let gc_line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .expect("read timeout")
            .expect("read ok")
            .expect("pid line");
        let gc_pid: u32 = gc_line.trim().parse().expect("valid pid");
        assert!(is_pid_alive(leader_pid));
        assert!(is_pid_alive(gc_pid));

        drop(proc);

        let mut reaped = false;
        for _ in 0..40 {
            if !is_pid_alive(leader_pid) && !is_pid_alive(gc_pid) {
                reaped = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            reaped,
            "shared reaper must terminate leader and grandchild on Drop"
        );
    }

    #[tokio::test]
    async fn stderr_drain_skips_oversize_line_and_captures_subsequent_line() {
        let data = b"this-stderr-line-exceeds-the-limit\nfinal-ok\n";
        let tail = StderrTail::new();
        drain_stderr_stream(&data[..], &tail.last, "test-driver", 12).await;
        assert_eq!(tail.last_line().as_deref(), Some("final-ok"));
    }

    #[tokio::test]
    async fn poll_pgid_retries_transient_unknown_until_empty() {
        let mut seq = [
            PgidEmptyStatus::Unknown,
            PgidEmptyStatus::Unknown,
            PgidEmptyStatus::Empty,
        ]
        .into_iter();
        let mut calls = 0usize;
        let status = poll_pgid_until_empty(|| {
            calls += 1;
            let next = seq.next().expect("probe result");
            async move { next }
        })
        .await;
        assert_eq!(status, PgidEmptyStatus::Empty);
        assert_eq!(calls, 3);
    }

    #[tokio::test]
    async fn poll_pgid_transitions_not_empty_through_unknown_to_empty() {
        let mut seq = [
            PgidEmptyStatus::NotEmpty,
            PgidEmptyStatus::Unknown,
            PgidEmptyStatus::Empty,
        ]
        .into_iter();
        let mut calls = 0usize;
        let status = poll_pgid_until_empty(|| {
            calls += 1;
            let next = seq.next().expect("probe result");
            async move { next }
        })
        .await;
        assert_eq!(status, PgidEmptyStatus::Empty);
        assert_eq!(calls, 3);
    }

    #[tokio::test]
    async fn poll_pgid_returns_unknown_when_persistent_past_deadline() {
        let start = Instant::now();
        let mut calls = 0usize;
        let status = poll_pgid_until_empty(|| {
            calls += 1;
            async { PgidEmptyStatus::Unknown }
        })
        .await;
        assert_eq!(status, PgidEmptyStatus::Unknown);
        assert!(calls >= 2, "expected multiple polls before deadline");
        assert!(start.elapsed() >= PGID_SETTLE_TIMEOUT);
    }

    #[tokio::test]
    async fn poll_pgid_exits_immediately_when_delayed_probe_crosses_deadline() {
        let delay = PGID_SETTLE_TIMEOUT + Duration::from_millis(20);
        let returned_at = Arc::new(StdMutex::new(None));
        let start = Instant::now();
        let mut calls = 0usize;
        let status = poll_pgid_until_empty(|| {
            calls += 1;
            let returned_at = Arc::clone(&returned_at);
            async move {
                tokio::time::sleep(delay).await;
                *returned_at.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                PgidEmptyStatus::Unknown
            }
        })
        .await;
        let post_probe = returned_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .expect("probe completed")
            .elapsed();
        assert_eq!(status, PgidEmptyStatus::Unknown);
        assert_eq!(calls, 1);
        assert!(start.elapsed() >= delay);
        assert!(
            post_probe < PGID_POLL_INTERVAL,
            "expected immediate return after delayed probe, took {post_probe:?}"
        );
    }
}
