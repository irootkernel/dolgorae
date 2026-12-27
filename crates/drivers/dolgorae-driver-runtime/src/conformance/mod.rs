#![cfg(feature = "test-support")]

//! Shared provider-neutral driver conformance suite (`TASK-111`, `ADR-002`, spec §11).
//!
//! Exposes a reusable contract test harness behind `feature = "test-support"` so
//! every Tier-1 structured driver crate verifies identical behavioral invariants
//! against its offline fake executable, and negative-control tests can prove that
//! invariant violations cause the suite to fail cleanly with [`ConformanceFailure`].

mod constraints;
mod scenarios;

use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dolgorae_spi::{
    ACTOR_TOKEN_ENV, AQUARIUM_CONTEXT_ENV, AccessMode, AgentDriver, ApprovalPolicy,
    DriverErrorKind, DriverFeatures, ResumeSpec, SessionCapabilities, SessionConstraints,
    SessionSpec,
};
use serde_json::Value;

pub use constraints::{
    CONFORMANCE_MCP_SECRET_KEY, CONFORMANCE_MCP_SECRET_VAL, ConstraintConformanceExpectations,
    ConstraintConformanceFactory, ConstraintConformancePrompts, ConstraintFaultMode,
    run_all_constraint_scenarios, run_all_constraint_scenarios_report,
    scenario_11_effective_settings_baseline_and_binary_identity,
    scenario_12_auth_mode_subscription_enforcement,
    scenario_13_write_scope_network_and_ephemeral_constraints,
    scenario_14_tool_surface_config_isolation_and_web_search_decoupling,
    scenario_15_read_roots_capability_and_enforcement,
    scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction,
    scenario_17_extended_tool_activity_record, scenario_18_unattended_workspace_editing_contract,
};
pub use scenarios::{
    scenario_01_probe_and_features, scenario_02_env_hygiene_and_correlation_context,
    scenario_03_streaming_turn_and_structured_output, scenario_04_interrupt_invariant,
    scenario_05_process_exit_ordering_invariant, scenario_06_failed_submission_invariant,
    scenario_07_single_active_turn_invariant,
    scenario_08_approval_policies_and_denial_completed_turn,
    scenario_09_classified_errors_and_native_code,
    scenario_10_graceful_teardown_exit_proof_and_idempotent_close,
};

/// Environment variable indicating the current test binary was re-executed with
/// poisoned provider API keys, correlation context, and actor token.
pub const SEEDED_ENV_MARKER: &str = "DG_CONFORMANCE_ENV_SEEDED";

/// Sentinel variable expected to survive child-process environment hygiene.
pub const PRESERVED_SENTINEL_ENV: &str = "DG_CONFORMANCE_PRESERVED_SENTINEL";

/// Expected value of [`PRESERVED_SENTINEL_ENV`] inside seeded env runs.
pub const PRESERVED_SENTINEL_VALUE: &str = "keep-oauth-env";

/// Poisoned inherited `AQUARIUM_CONTEXT` value seeded for env-hygiene tests.
pub const POISONED_INHERITED_CONTEXT: &str = r#"{"v":1,"refs":["aq:daemon:poison:inherited"]}"#;

/// Poisoned inherited actor token value seeded for env-hygiene tests.
pub const POISONED_ACTOR_TOKEN: &str = "poison-actor-token";

const SEEDED_SUBTEST_TIMEOUT: Duration = Duration::from_secs(60);
const SEEDED_POLL_INTERVAL: Duration = Duration::from_millis(25);

static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Structured failure returned by any conformance scenario when an invariant is violated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConformanceFailure {
    pub scenario: &'static str,
    pub message: String,
}

impl ConformanceFailure {
    pub fn new(scenario: &'static str, message: impl Into<String>) -> Self {
        Self {
            scenario,
            message: message.into(),
        }
    }
}

impl fmt::Display for ConformanceFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.scenario, self.message)
    }
}

impl std::error::Error for ConformanceFailure {}

/// Per-scenario execution summary collected by [`run_all_base_scenarios_report`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScenarioOutcome {
    pub scenario: &'static str,
    pub passed: bool,
    pub detail: Option<String>,
}

/// Summary report for a full base conformance suite execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConformanceReport {
    pub driver_id: String,
    pub outcomes: Vec<ScenarioOutcome>,
}

impl ConformanceReport {
    pub fn passed_count(&self) -> usize {
        self.outcomes.iter().filter(|o| o.passed).count()
    }

    pub fn failed_count(&self) -> usize {
        self.outcomes.iter().filter(|o| !o.passed).count()
    }

    pub fn is_ok(&self) -> bool {
        self.outcomes.iter().all(|o| o.passed)
    }
}

/// Expected classified error observation for scenario 9 (spec §11.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedClassifiedError {
    pub kind: DriverErrorKind,
    pub native_code: Option<String>,
    pub will_retry: Option<bool>,
}

/// Deterministic prompt triggers understood by a driver's offline fake executable.
#[derive(Debug, Clone)]
pub struct ConformancePrompts {
    /// Emits streaming deltas, tool activity, assistant message (with JSON for `output_schema`),
    /// token usage, and `TurnCompleted(Completed)`.
    pub basic_stream: String,
    /// Completes cleanly with `TurnCompleted(Completed)` after a short turn.
    pub simple_ok: String,
    /// Stays active until `interrupt_turn` arrives, then ends with `TurnCompleted(Interrupted)`.
    pub interruptible: String,
    /// Exits unexpectedly mid-turn without emitting a normal `TurnCompleted`.
    pub crash_mid_turn: String,
    /// Optional trigger that acknowledges turn start and immediately exits before `TurnStarted`.
    pub ack_then_exit: Option<String>,
    /// Synchronously rejects turn submission with an error and emits no `TurnStarted`.
    pub reject_submission: String,
    /// Optional trigger that delays turn-start acknowledgement so overlapping `send_turn` can be tested.
    pub slow_turn_ack: Option<String>,
    /// Emits multiple interaction requests (including allow/deny candidates) and completes normally.
    pub approval_all: String,
    /// Emits a mix of in-workspace file change and out-of-scope/escalation requests, completing normally.
    pub auto_scoped_mix: String,
    /// Requests a file change inside the workspace under `ReadOnly`, completing normally after denial.
    pub readonly_file_change: String,
    /// Emits known classified error events and an unseen code falling back to `ProviderErrorUnknown`.
    pub classified_errors: String,
    /// Spawns a lingering grandchild in the same process group, reports its PID, and completes normally.
    pub spawn_grandchild: String,
    /// Per-turn effort value sent in scenario 3 to verify `TurnAck.effort_applied`.
    pub turn_effort: Option<String>,
    /// Prefix inside `AssistantMessage.text` carrying the grandchild PID (default `"GRANDCHILD_PID="`).
    pub grandchild_pid_prefix: String,
}

/// Driver-specific expected capability declarations and error mappings.
#[derive(Debug, Clone)]
pub struct ConformanceExpectations {
    /// Optional exact `cli_version` string returned by probing the fake binary.
    pub expected_cli_version: Option<String>,
    /// Expected structured `DriverFeatures` advertised by `probe()`.
    pub features: DriverFeatures,
    /// Expected `SessionCapabilities` reported by `session.session_capabilities()`.
    pub session_capabilities: SessionCapabilities,
    /// Expected `TurnAck.effort_applied` when `ConformancePrompts::turn_effort` is supplied.
    pub per_turn_effort_applied: Option<bool>,
    /// Expected parsed `structured_output` JSON value when native output schema is supported.
    pub expected_structured_output: Option<Value>,
    /// Expected `(kind, native_code)` for synchronous turn-start rejection in scenario 6.
    pub rejected_submission_error: Option<(DriverErrorKind, Option<String>)>,
    /// Expected sequence of classified error events in scenario 9.
    pub classified_errors: Vec<ExpectedClassifiedError>,
    /// Whether scenario 10 must verify a live grandchild is reaped by `close()`.
    pub verifies_grandchild_reap: bool,
    /// Whether scenarios 5 and 10 expect real OS `ExitProof` (`pgid.is_some()` and non-`Unknown` leader exit).
    pub expects_process_exit_proof: bool,
    /// Whether the runtime enforces an OS sandbox when evaluating `CommandApproval` under `AutoApproveScoped`.
    pub os_sandboxed: bool,
    /// Opaque provider session identifier passed to `resume_session()` during env-hygiene verification.
    pub resume_session_id: String,
}

/// Provider-neutral adapter supplied by each driver crate to run the shared conformance suite.
pub trait ConformanceDriverFactory: Send + Sync {
    /// Stable canonical driver identifier (for example `"driver-x"`).
    fn driver_id(&self) -> &'static str;

    /// Path to the offline fake executable for this driver.
    fn fake_binary(&self) -> PathBuf;

    /// Constructs an [`AgentDriver`] bound to the given executable path.
    ///
    /// Called with [`Self::fake_binary`], a generated environment-inspector wrapper
    /// script, and a nonexistent executable path to verify unavailable probes.
    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver>;

    /// Constructs the default [`AgentDriver`] for non-wrapper scenarios.
    ///
    /// Negative-control wrappers may override this to decorate sessions returned by
    /// the real driver while leaving `driver_for_binary` intact.
    fn driver(&self) -> Box<dyn AgentDriver> {
        self.driver_for_binary(self.fake_binary())
    }

    /// Builds a baseline [`SessionSpec`] for the given workspace, access mode, and approval policy.
    fn session_spec(
        &self,
        workspace: PathBuf,
        access: AccessMode,
        approval_policy: ApprovalPolicy,
    ) -> SessionSpec {
        SessionSpec {
            workspace,
            role_instructions: Some("Be concise.".to_owned()),
            model: None,
            effort: None,
            access,
            approval_policy,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        }
    }

    /// Builds a baseline [`ResumeSpec`] for the given provider session ID and workspace.
    fn resume_spec(
        &self,
        provider_session_id: String,
        workspace: PathBuf,
        access: AccessMode,
        approval_policy: ApprovalPolicy,
    ) -> ResumeSpec {
        ResumeSpec {
            provider_session_id,
            workspace,
            role_instructions: None,
            model: None,
            effort: None,
            access,
            approval_policy,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        }
    }

    /// Driver-specific auth/endpoint override variables stripped from every child spawn.
    fn denied_env_vars(&self) -> &[&'static str];

    /// Representative non-driver variables expected to survive child env hygiene verbatim.
    fn preserved_env_vars(&self) -> &[&'static str];

    /// Returns the deterministic prompt triggers supported by this driver's fake executable.
    fn prompts(&self) -> ConformancePrompts;

    /// Returns the expected capabilities and error classifications for this driver.
    fn expectations(&self) -> ConformanceExpectations;
}

/// RAII temporary workspace directory removed automatically on drop.
pub(crate) struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    pub(crate) fn new(label: &'static str) -> Result<Self, ConformanceFailure> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "dolgorae-conformance-{label}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).map_err(|e| {
            ConformanceFailure::new(label, format!("failed to create temp dir: {e}"))
        })?;
        Ok(Self { path })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Deterministic value seeded for each factory-declared preserved environment variable.
pub(crate) fn seeded_preserved_value(key: &str) -> String {
    format!("keep-env-{key}")
}

/// Re-executes the current test binary with poisoned driver-specific denied env vars,
/// preserved env vars, `AQUARIUM_CONTEXT`, `DOLGORAE_ACTOR_TOKEN`, and [`PRESERVED_SENTINEL_ENV`].
///
/// Returns:
/// - `Ok(true)` when the current process is already the seeded child test process;
///   callers should proceed to run the conformance suite.
/// - `Ok(false)` when this call spawned the seeded child process and it passed;
///   callers should return immediately.
/// - `Err(ConformanceFailure)` if spawning failed, zero tests matched `test_filter`,
///   or the seeded child exited non-zero.
pub fn run_seeded_env_subtest(
    test_filter: &str,
    denied_env_vars: &[&str],
    preserved_env_vars: &[&str],
) -> Result<bool, ConformanceFailure> {
    if std::env::var(SEEDED_ENV_MARKER).as_deref() == Ok("1") {
        return Ok(true);
    }

    let exe = std::env::current_exe().map_err(|e| {
        ConformanceFailure::new("seeded_env", format!("resolve current_exe failed: {e}"))
    })?;
    let mut cmd = StdCommand::new(exe);
    cmd.env(SEEDED_ENV_MARKER, "1")
        .env(PRESERVED_SENTINEL_ENV, PRESERVED_SENTINEL_VALUE)
        .env(AQUARIUM_CONTEXT_ENV, POISONED_INHERITED_CONTEXT)
        .env(ACTOR_TOKEN_ENV, POISONED_ACTOR_TOKEN);
    for key in denied_env_vars {
        cmd.env(key, format!("sk-poison-{key}"));
    }
    for key in preserved_env_vars {
        cmd.env(key, seeded_preserved_value(key));
    }
    cmd.args(["--exact", test_filter, "--nocapture"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().map_err(|e| {
        ConformanceFailure::new("seeded_env", format!("spawn seeded child failed: {e}"))
    })?;

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let stdout_thread = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut pipe) = stdout_pipe {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });
    let stderr_thread = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut pipe) = stderr_pipe {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });

    let deadline = Instant::now() + SEEDED_SUBTEST_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let stdout = String::from_utf8_lossy(&stdout_thread.join().unwrap_or_default())
                        .into_owned();
                    let stderr = String::from_utf8_lossy(&stderr_thread.join().unwrap_or_default())
                        .into_owned();
                    return Err(ConformanceFailure::new(
                        "seeded_env",
                        format!(
                            "seeded subtest '{test_filter}' timed out after {SEEDED_SUBTEST_TIMEOUT:?}:\n--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}"
                        ),
                    ));
                }
                std::thread::sleep(SEEDED_POLL_INTERVAL);
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(ConformanceFailure::new(
                    "seeded_env",
                    format!("wait for seeded child failed: {e}"),
                ));
            }
        }
    };

    let stdout_bytes = stdout_thread.join().unwrap_or_default();
    let stderr_bytes = stderr_thread.join().unwrap_or_default();
    let stdout = String::from_utf8_lossy(&stdout_bytes);
    let stderr = String::from_utf8_lossy(&stderr_bytes);
    if !status.success() {
        return Err(ConformanceFailure::new(
            "seeded_env",
            format!(
                "seeded subtest '{test_filter}' failed ({status}):\n--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}"
            ),
        ));
    }
    if stdout.contains("running 0 tests") {
        return Err(ConformanceFailure::new(
            "seeded_env",
            format!("seeded subtest filter '{test_filter}' matched 0 tests:\n{stdout}"),
        ));
    }
    Ok(false)
}

/// Creates an executable Python 3 wrapper script in `dir` that appends observed
/// environment variables to `dump_path` as JSONL before exec'ing `target_binary`.
pub fn make_env_inspector_wrapper(
    dir: &Path,
    dump_path: &Path,
    target_binary: &Path,
    denied_env_vars: &[&str],
    preserved_env_vars: &[&str],
) -> Result<PathBuf, ConformanceFailure> {
    use std::os::unix::fs::PermissionsExt;

    let mut inspected_keys: Vec<&str> =
        Vec::with_capacity(denied_env_vars.len() + preserved_env_vars.len() + 4);
    inspected_keys.extend_from_slice(denied_env_vars);
    inspected_keys.extend_from_slice(preserved_env_vars);
    inspected_keys.extend([
        AQUARIUM_CONTEXT_ENV,
        ACTOR_TOKEN_ENV,
        "DOLGORAE_LEAK",
        PRESERVED_SENTINEL_ENV,
    ]);
    let keys_json = serde_json::to_string(&inspected_keys).map_err(|e| {
        ConformanceFailure::new("env_wrapper", format!("serialize inspected keys: {e}"))
    })?;
    let dump_json = serde_json::to_string(&dump_path.to_string_lossy().into_owned())
        .map_err(|e| ConformanceFailure::new("env_wrapper", format!("serialize dump path: {e}")))?;
    let target_json = serde_json::to_string(&target_binary.to_string_lossy().into_owned())
        .map_err(|e| {
            ConformanceFailure::new("env_wrapper", format!("serialize target path: {e}"))
        })?;

    let wrapper = dir.join("inspect-driver-env.py");
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys

dump_path = {dump_json}
target = {target_json}
keys = {keys_json}
record = {{"args": sys.argv[1:]}}
for k in keys:
    record[k] = os.environ.get(k)
record["has_path"] = bool(os.environ.get("PATH"))
with open(dump_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(record) + "\n")

if os.access(target, os.X_OK):
    os.execv(target, [target, *sys.argv[1:]])
os.execvp("python3", ["python3", target, *sys.argv[1:]])
"#
    );

    std::fs::write(&wrapper, script).map_err(|e| {
        ConformanceFailure::new("env_wrapper", format!("write inspector wrapper: {e}"))
    })?;
    let mut perms = std::fs::metadata(&wrapper)
        .map_err(|e| ConformanceFailure::new("env_wrapper", format!("stat wrapper: {e}")))?
        .permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&wrapper, perms)
        .map_err(|e| ConformanceFailure::new("env_wrapper", format!("chmod wrapper: {e}")))?;
    Ok(wrapper)
}

/// Runs all 10 base contract scenarios in sequence, collecting every scenario's outcome.
pub async fn run_all_base_scenarios_report(
    factory: &dyn ConformanceDriverFactory,
) -> ConformanceReport {
    let mut outcomes = Vec::with_capacity(10);

    let mut record = |name: &'static str, res: Result<(), ConformanceFailure>| match res {
        Ok(()) => outcomes.push(ScenarioOutcome {
            scenario: name,
            passed: true,
            detail: None,
        }),
        Err(err) => outcomes.push(ScenarioOutcome {
            scenario: name,
            passed: false,
            detail: Some(err.to_string()),
        }),
    };

    record(
        "01_probe_and_features",
        scenario_01_probe_and_features(factory).await,
    );
    record(
        "02_env_hygiene_and_correlation_context",
        scenario_02_env_hygiene_and_correlation_context(factory).await,
    );
    record(
        "03_streaming_turn_and_structured_output",
        scenario_03_streaming_turn_and_structured_output(factory).await,
    );
    record(
        "04_interrupt_invariant",
        scenario_04_interrupt_invariant(factory).await,
    );
    record(
        "05_process_exit_ordering_invariant",
        scenario_05_process_exit_ordering_invariant(factory).await,
    );
    record(
        "06_failed_submission_invariant",
        scenario_06_failed_submission_invariant(factory).await,
    );
    record(
        "07_single_active_turn_invariant",
        scenario_07_single_active_turn_invariant(factory).await,
    );
    record(
        "08_approval_policies_and_denial_completed_turn",
        scenario_08_approval_policies_and_denial_completed_turn(factory).await,
    );
    record(
        "09_classified_errors_and_native_code",
        scenario_09_classified_errors_and_native_code(factory).await,
    );
    record(
        "10_graceful_teardown_exit_proof_and_idempotent_close",
        scenario_10_graceful_teardown_exit_proof_and_idempotent_close(factory).await,
    );

    ConformanceReport {
        driver_id: factory.driver_id().to_owned(),
        outcomes,
    }
}

/// Runs all 10 base contract scenarios and returns `Err` on the first failure.
pub async fn run_all_base_scenarios(
    factory: &dyn ConformanceDriverFactory,
) -> Result<ConformanceReport, ConformanceFailure> {
    let report = run_all_base_scenarios_report(factory).await;
    if let Some(failed) = report.outcomes.iter().find(|o| !o.passed) {
        return Err(ConformanceFailure::new(
            failed.scenario,
            failed
                .detail
                .clone()
                .unwrap_or_else(|| "scenario failed".to_owned()),
        ));
    }
    Ok(report)
}

#[cfg(test)]
mod constraint_negative_controls;
#[cfg(test)]
mod negative_controls;
