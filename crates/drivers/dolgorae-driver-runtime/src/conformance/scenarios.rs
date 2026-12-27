#![cfg(feature = "test-support")]

//! Implementation of the 10 provider-neutral base driver conformance scenarios
//! (spec §11.1–11.4, §13.2, §14.2, §15.4).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::Path;
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;

use dolgorae_spi::{
    ACTOR_TOKEN_ENV, AQUARIUM_CONTEXT_ENV, AccessMode, ApprovalPolicy, AutoDecision, DecisionKind,
    DriverCapabilities, DriverErrorKind, EventReceiver, InteractionAnswer, InteractionKind,
    InteractionRequest, LeaderExitStatus, NormalizedEvent, OutputSchemaSupport, PgidEmptyStatus,
    SettingScope, ToolActivityStatus, TurnInput, TurnTerminalStatus, evaluate_interaction,
};
use serde_json::{Value, json};

use crate::conformance::{
    ConformanceDriverFactory, ConformanceFailure, PRESERVED_SENTINEL_ENV, PRESERVED_SENTINEL_VALUE,
    TempDirGuard, make_env_inspector_wrapper, seeded_preserved_value,
};

const OP_TIMEOUT: Duration = Duration::from_secs(15);
const EVENT_TIMEOUT: Duration = Duration::from_secs(5);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(15);
const QUIET_WINDOW: Duration = Duration::from_millis(120);

fn fail(scenario: &'static str, msg: impl Into<String>) -> ConformanceFailure {
    ConformanceFailure::new(scenario, msg)
}

fn ensure(
    scenario: &'static str,
    condition: bool,
    msg: impl FnOnce() -> String,
) -> Result<(), ConformanceFailure> {
    if condition {
        Ok(())
    } else {
        Err(fail(scenario, msg()))
    }
}

async fn timed_op<T, F: Future<Output = T>>(
    scenario: &'static str,
    op_label: &str,
    fut: F,
) -> Result<T, ConformanceFailure> {
    tokio::time::timeout(OP_TIMEOUT, fut).await.map_err(|_| {
        fail(
            scenario,
            format!("{op_label} timed out after {OP_TIMEOUT:?}"),
        )
    })
}

async fn next_event(
    scenario: &'static str,
    rx: &mut EventReceiver,
    timeout: Duration,
) -> Result<NormalizedEvent, ConformanceFailure> {
    match tokio::time::timeout(timeout, rx.recv()).await {
        Ok(Some(ev)) => Ok(ev),
        Ok(None) => Err(fail(scenario, "event channel closed unexpectedly")),
        Err(_) => Err(fail(
            scenario,
            format!("timed out waiting for normalized event after {timeout:?}"),
        )),
    }
}

fn remaining_until(
    scenario: &'static str,
    deadline: tokio::time::Instant,
    label: &str,
) -> Result<Duration, ConformanceFailure> {
    let now = tokio::time::Instant::now();
    if now >= deadline {
        return Err(fail(
            scenario,
            format!("overall drain deadline ({DRAIN_TIMEOUT:?}) exceeded while {label}"),
        ));
    }
    Ok((deadline - now).min(EVENT_TIMEOUT))
}

async fn drain_until_turn_completed(
    scenario: &'static str,
    rx: &mut EventReceiver,
) -> Result<(Vec<NormalizedEvent>, String, TurnTerminalStatus), ConformanceFailure> {
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    let mut events = Vec::new();
    loop {
        let wait = remaining_until(scenario, deadline, "waiting for TurnCompleted")?;
        let ev = next_event(scenario, rx, wait).await?;
        if let NormalizedEvent::TurnCompleted {
            ref turn_id,
            status,
            ..
        } = ev
        {
            let tid = turn_id.clone();
            events.push(ev);
            return Ok((events, tid, status));
        }
        events.push(ev);
    }
}

async fn drain_until_session_closed(
    scenario: &'static str,
    rx: &mut EventReceiver,
) -> Result<Vec<NormalizedEvent>, ConformanceFailure> {
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    let mut events = Vec::new();
    loop {
        let wait = remaining_until(scenario, deadline, "waiting for SessionClosed")?;
        match tokio::time::timeout(wait, rx.recv()).await {
            Ok(Some(ev)) => {
                let saw_closed = matches!(ev, NormalizedEvent::SessionClosed { .. });
                events.push(ev);
                if saw_closed {
                    // Drain any buffered/immediate post-SessionClosed events (such as a late
                    // TurnCompleted(Failed)) so ordering violations (tc_idx > sc_idx) are caught.
                    let post_deadline = tokio::time::Instant::now() + QUIET_WINDOW;
                    loop {
                        let now = tokio::time::Instant::now();
                        if now >= post_deadline {
                            break;
                        }
                        match tokio::time::timeout(post_deadline - now, rx.recv()).await {
                            Ok(Some(extra)) => events.push(extra),
                            Ok(None) | Err(_) => break,
                        }
                    }
                    return Ok(events);
                }
            }
            Ok(None) => return Ok(events),
            Err(_) => {
                return Err(fail(
                    scenario,
                    format!(
                        "timed out waiting for SessionClosed after {wait:?}; observed: {events:?}"
                    ),
                ));
            }
        }
    }
}

fn turn_input(text: impl Into<String>, effort: Option<String>) -> TurnInput {
    TurnInput {
        text: text.into(),
        effort,
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResolvedOutcome {
    Allowed,
    Denied,
    Submitted,
    Other,
}

fn classify_resolved_decision(request: &InteractionRequest, decision_id: &str) -> ResolvedOutcome {
    if let Some(opt) = request
        .decisions
        .iter()
        .find(|d| d.decision_id == decision_id)
    {
        return match opt.kind {
            DecisionKind::AllowOnce | DecisionKind::AllowSession => ResolvedOutcome::Allowed,
            DecisionKind::DenyOnce | DecisionKind::DenySession | DecisionKind::Cancel => {
                ResolvedOutcome::Denied
            }
            DecisionKind::Submit => ResolvedOutcome::Submitted,
            DecisionKind::Unknown => ResolvedOutcome::Other,
        };
    }
    match decision_id {
        "allow_once" | "allow_session" | "allow" => ResolvedOutcome::Allowed,
        "deny_once" | "deny_session" | "deny" | "cancel" => ResolvedOutcome::Denied,
        "submit" => ResolvedOutcome::Submitted,
        _ => ResolvedOutcome::Other,
    }
}

fn read_env_records(scenario: &'static str, path: &Path) -> Result<Vec<Value>, ConformanceFailure> {
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => {
            return Err(fail(scenario, format!("failed to read env dump file: {e}")));
        }
    };
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            serde_json::from_str::<Value>(l)
                .map_err(|e| fail(scenario, format!("invalid json in env dump: {e}")))
        })
        .collect()
}

fn verify_env_batch(
    scenario: &'static str,
    phase: &str,
    added: &[Value],
    denied_env_vars: &[&str],
    preserved_env_vars: &[&str],
    expected_context: Option<&str>,
) -> Result<(), ConformanceFailure> {
    ensure(scenario, !added.is_empty(), || {
        format!("{phase}: expected at least one inspected child spawn, got 0")
    })?;

    let mut matched_expected_context = false;
    for (idx, rec) in added.iter().enumerate() {
        for key in denied_env_vars {
            ensure(scenario, rec[key].is_null(), || {
                format!(
                    "{phase} spawn #{idx} leaked denied env var {key}={}",
                    rec[key]
                )
            })?;
        }
        for key in preserved_env_vars {
            let expected = seeded_preserved_value(key);
            ensure(scenario, rec[key] == expected, || {
                format!(
                    "{phase} spawn #{idx} failed to preserve {key}: expected {expected:?}, got {}",
                    rec[key]
                )
            })?;
        }
        ensure(scenario, rec[ACTOR_TOKEN_ENV].is_null(), || {
            format!(
                "{phase} spawn #{idx} leaked {ACTOR_TOKEN_ENV}={}",
                rec[ACTOR_TOKEN_ENV]
            )
        })?;
        ensure(scenario, rec["DOLGORAE_LEAK"].is_null(), || {
            format!(
                "{phase} spawn #{idx} leaked DOLGORAE_LEAK={}",
                rec["DOLGORAE_LEAK"]
            )
        })?;
        ensure(
            scenario,
            rec[PRESERVED_SENTINEL_ENV] == PRESERVED_SENTINEL_VALUE,
            || {
                format!(
                    "{phase} spawn #{idx} failed to preserve base OS env {PRESERVED_SENTINEL_ENV}: got {}",
                    rec[PRESERVED_SENTINEL_ENV]
                )
            },
        )?;
        ensure(scenario, rec["has_path"] == true, || {
            format!("{phase} spawn #{idx} stripped PATH")
        })?;

        match expected_context {
            None => {
                ensure(scenario, rec[AQUARIUM_CONTEXT_ENV].is_null(), || {
                    format!(
                        "{phase} spawn #{idx} leaked AQUARIUM_CONTEXT={}",
                        rec[AQUARIUM_CONTEXT_ENV]
                    )
                })?;
            }
            Some(expected_ctx) => {
                let ctx_val = &rec[AQUARIUM_CONTEXT_ENV];
                if ctx_val == expected_ctx {
                    matched_expected_context = true;
                } else {
                    // Auxiliary pre-flight spawns (such as auth checks) may strip AQUARIUM_CONTEXT,
                    // but no spawn may ever leak an inherited or unexpected AQUARIUM_CONTEXT.
                    ensure(scenario, ctx_val.is_null(), || {
                        format!(
                            "{phase} spawn #{idx} observed unexpected AQUARIUM_CONTEXT={ctx_val}, expected {expected_ctx} (or null for auxiliary probe)"
                        )
                    })?;
                }
            }
        }
    }

    if let Some(expected_ctx) = expected_context {
        ensure(scenario, matched_expected_context, || {
            format!(
                "{phase} did not forward explicit AQUARIUM_CONTEXT={expected_ctx} in any of {} added spawn(s): {added:?}",
                added.len()
            )
        })?;
    }

    Ok(())
}

fn pid_is_alive(pid: u32) -> bool {
    StdCommand::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Ensures any lingering test grandchild PID is cleaned up even if a scenario fails.
struct PidCleanupGuard(Option<u32>);

impl Drop for PidCleanupGuard {
    fn drop(&mut self) {
        if let Some(pid) = self.0
            && pid_is_alive(pid)
        {
            let _ = StdCommand::new("/bin/kill")
                .args(["-9", &pid.to_string()])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status();
        }
    }
}

#[allow(deprecated)]
fn verify_features_and_deprecated_booleans(
    scenario: &'static str,
    caps: &DriverCapabilities,
) -> Result<(), ConformanceFailure> {
    match caps.features.output_schema {
        OutputSchemaSupport::NativePerTurn | OutputSchemaSupport::NativeSessionOnly => {
            ensure(scenario, caps.native_output_schema, || {
                format!(
                    "features.output_schema={:?} requires deprecated native_output_schema=true",
                    caps.features.output_schema
                )
            })?;
            ensure(scenario, caps.native_session_output_schema(), || {
                "native_session_output_schema() returned false for native output_schema".into()
            })?;
        }
        OutputSchemaSupport::PromptValidated => {
            ensure(scenario, !caps.native_output_schema, || {
                "features.output_schema=PromptValidated requires deprecated native_output_schema=false"
                    .into()
            })?;
            ensure(scenario, !caps.native_session_output_schema(), || {
                "native_session_output_schema() returned true for PromptValidated".into()
            })?;
        }
        OutputSchemaSupport::Unknown => {}
    }

    match caps.features.effort_scope {
        SettingScope::PerTurn | SettingScope::Session => {
            ensure(scenario, caps.supports_effort, || {
                format!(
                    "features.effort_scope={:?} requires deprecated supports_effort=true",
                    caps.features.effort_scope
                )
            })?;
            ensure(
                scenario,
                caps.effort_scope() == caps.features.effort_scope,
                || {
                    format!(
                        "effort_scope() {:?} disagreed with features.effort_scope {:?}",
                        caps.effort_scope(),
                        caps.features.effort_scope
                    )
                },
            )?;
        }
        SettingScope::Unsupported => {
            ensure(scenario, !caps.supports_effort, || {
                "features.effort_scope=Unsupported requires deprecated supports_effort=false".into()
            })?;
            ensure(
                scenario,
                caps.effort_scope() == SettingScope::Unsupported,
                || {
                    format!(
                        "effort_scope() returned {:?} for Unsupported",
                        caps.effort_scope()
                    )
                },
            )?;
        }
        SettingScope::Unknown => {}
    }

    if let Some(expected) = caps.features.interactive_approval {
        ensure(
            scenario,
            caps.supports_interactive_approval == expected,
            || {
                format!(
                    "features.interactive_approval=Some({expected}) contradicted supports_interactive_approval={}",
                    caps.supports_interactive_approval
                )
            },
        )?;
    }

    if let Some(expected) = caps.features.mcp_injection {
        ensure(scenario, caps.supports_mcp_injection == expected, || {
            format!(
                "features.mcp_injection=Some({expected}) contradicted supports_mcp_injection={}",
                caps.supports_mcp_injection
            )
        })?;
        ensure(scenario, caps.mcp_injection_supported() == expected, || {
            format!(
                "mcp_injection_supported()={} contradicted features.mcp_injection=Some({expected})",
                caps.mcp_injection_supported()
            )
        })?;
    }

    if let Some(expected) = caps.features.resume {
        ensure(scenario, caps.supports_resume == expected, || {
            format!(
                "features.resume=Some({expected}) contradicted supports_resume={}",
                caps.supports_resume
            )
        })?;
        ensure(scenario, caps.resume_supported() == expected, || {
            format!(
                "resume_supported()={} contradicted features.resume=Some({expected})",
                caps.resume_supported()
            )
        })?;
    }

    Ok(())
}

/// Scenario 1: Probe & structured `DriverFeatures` consistency with deprecated
/// booleans, plus clean unavailable probe for a missing binary.
pub async fn scenario_01_probe_and_features(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "01_probe_and_features";
    let expectations = factory.expectations();
    let driver = factory.driver();

    ensure(SCENARIO, driver.driver_id() == factory.driver_id(), || {
        format!(
            "driver_id mismatch: got '{}', expected '{}'",
            driver.driver_id(),
            factory.driver_id()
        )
    })?;

    let caps = timed_op(SCENARIO, "probe()", driver.probe())
        .await?
        .map_err(|e| fail(SCENARIO, format!("probe() returned Err: {e}")))?;

    ensure(SCENARIO, caps.driver_id == factory.driver_id(), || {
        format!(
            "probe().driver_id mismatch: got '{}', expected '{}'",
            caps.driver_id,
            factory.driver_id()
        )
    })?;
    ensure(SCENARIO, caps.available, || {
        format!(
            "probe() reported available=false (reason={:?})",
            caps.unavailable_reason
        )
    })?;
    ensure(SCENARIO, caps.unavailable_reason.is_none(), || {
        format!(
            "available probe must have unavailable_reason=None, got {:?}",
            caps.unavailable_reason
        )
    })?;
    ensure(
        SCENARIO,
        caps.cli_version
            .as_deref()
            .is_some_and(|v| !v.trim().is_empty()),
        || {
            format!(
                "available probe must populate cli_version, got {:?}",
                caps.cli_version
            )
        },
    )?;
    if let Some(expected_ver) = expectations.expected_cli_version.as_deref() {
        ensure(
            SCENARIO,
            caps.cli_version.as_deref() == Some(expected_ver),
            || {
                format!(
                    "cli_version mismatch: got {:?}, expected Some({expected_ver:?})",
                    caps.cli_version
                )
            },
        )?;
    }
    ensure(SCENARIO, caps.features == expectations.features, || {
        format!(
            "DriverFeatures mismatch:\n  got:      {:?}\n  expected: {:?}",
            caps.features, expectations.features
        )
    })?;
    verify_features_and_deprecated_booleans(SCENARIO, &caps)?;

    // Missing binary probe MUST succeed with available=false and a non-empty unavailable_reason.
    let dir = TempDirGuard::new("probe-missing")?;
    let missing_bin = dir.path().join("nonexistent-provider-binary-conformance");
    let missing_driver = factory.driver_for_binary(missing_bin);
    let missing_caps = timed_op(SCENARIO, "missing probe()", missing_driver.probe())
        .await?
        .map_err(|e| {
            fail(
                SCENARIO,
                format!("missing binary probe() must return Ok(unavailable), got Err({e})"),
            )
        })?;
    ensure(
        SCENARIO,
        missing_caps.driver_id == factory.driver_id(),
        || {
            format!(
                "missing probe driver_id mismatch: got '{}', expected '{}'",
                missing_caps.driver_id,
                factory.driver_id()
            )
        },
    )?;
    ensure(SCENARIO, !missing_caps.available, || {
        "missing binary probe() unexpectedly reported available=true".into()
    })?;
    ensure(
        SCENARIO,
        missing_caps
            .unavailable_reason
            .as_deref()
            .is_some_and(|r| !r.trim().is_empty()),
        || {
            format!(
                "missing binary probe() must populate unavailable_reason, got {:?}",
                missing_caps.unavailable_reason
            )
        },
    )?;

    Ok(())
}

/// Scenario 2: Child-process environment hygiene & Correlation Context across
/// `probe()`, `start_session()`, and `resume_session()` (spec §13.2, §15.4).
pub async fn scenario_02_env_hygiene_and_correlation_context(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "02_env_hygiene_and_correlation_context";
    let denied = factory.denied_env_vars();
    let preserved = factory.preserved_env_vars();

    // Require parent process to genuinely carry poisoned & preserved env vars so scrubbing and preservation are proven.
    for key in denied {
        ensure(SCENARIO, std::env::var(key).is_ok(), || {
            format!(
                "parent test process is missing seeded {key}; invoke run_seeded_env_subtest() first"
            )
        })?;
    }
    for key in preserved {
        let expected = seeded_preserved_value(key);
        ensure(
            SCENARIO,
            std::env::var(key).as_deref() == Ok(expected.as_str()),
            || {
                format!(
                    "parent test process is missing seeded {key}={expected}; invoke run_seeded_env_subtest() first"
                )
            },
        )?;
    }
    ensure(
        SCENARIO,
        std::env::var(AQUARIUM_CONTEXT_ENV).is_ok(),
        || {
            "parent test process is missing seeded AQUARIUM_CONTEXT; invoke run_seeded_env_subtest() first"
            .into()
        },
    )?;
    ensure(SCENARIO, std::env::var(ACTOR_TOKEN_ENV).is_ok(), || {
        "parent test process is missing seeded DOLGORAE_ACTOR_TOKEN; invoke run_seeded_env_subtest() first"
            .into()
    })?;
    ensure(
        SCENARIO,
        std::env::var(PRESERVED_SENTINEL_ENV).as_deref() == Ok(PRESERVED_SENTINEL_VALUE),
        || {
            format!(
                "parent test process is missing seeded {PRESERVED_SENTINEL_ENV}={PRESERVED_SENTINEL_VALUE}"
            )
        },
    )?;

    let dir = TempDirGuard::new("env-hygiene")?;
    let dump_file = dir.path().join("env_records.jsonl");
    let wrapper = make_env_inspector_wrapper(
        dir.path(),
        &dump_file,
        &factory.fake_binary(),
        denied,
        preserved,
    )?;
    let driver = factory.driver_for_binary(wrapper);
    let expectations = factory.expectations();

    // 1. probe(): strips driver-denied vars, AQUARIUM_CONTEXT, and DOLGORAE_ACTOR_TOKEN while preserving non-driver vars.
    let before = read_env_records(SCENARIO, &dump_file)?.len();
    let caps = timed_op(SCENARIO, "probe via env wrapper", driver.probe())
        .await?
        .map_err(|e| fail(SCENARIO, format!("probe via env wrapper failed: {e}")))?;
    ensure(SCENARIO, caps.available, || {
        format!(
            "probe via env wrapper reported unavailable: {:?}",
            caps.unavailable_reason
        )
    })?;
    let records = read_env_records(SCENARIO, &dump_file)?;
    verify_env_batch(
        SCENARIO,
        "probe()",
        &records[before..],
        denied,
        preserved,
        None,
    )?;

    // 2. start_session() with explicit AQUARIUM_CONTEXT + attempted denied-var & DOLGORAE_* injection.
    let before = records.len();
    let start_ctx =
        r#"{"v":1,"refs":["aq:dolgorae:session:sess-conf","aq:dolgorae:root-session:sess-conf"]}"#;
    let mut start_spec = factory.session_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    start_spec
        .env
        .insert(AQUARIUM_CONTEXT_ENV.to_owned(), start_ctx.to_owned());
    start_spec
        .env
        .insert(ACTOR_TOKEN_ENV.to_owned(), "spec-actor-token".to_owned());
    start_spec
        .env
        .insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
    for key in denied {
        start_spec
            .env
            .insert((*key).to_owned(), format!("sk-spec-{key}"));
    }
    let s1 = timed_op(
        SCENARIO,
        "start_session(with_context)",
        driver.start_session(start_spec),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("start_session with context failed: {e}")))?;
    timed_op(SCENARIO, "close s1", s1.close())
        .await?
        .map_err(|e| fail(SCENARIO, format!("close s1 failed: {e}")))?;
    let records = read_env_records(SCENARIO, &dump_file)?;
    verify_env_batch(
        SCENARIO,
        "start_session(with_context)",
        &records[before..],
        denied,
        preserved,
        Some(start_ctx),
    )?;

    // 3. start_session() with empty env removes inherited AQUARIUM_CONTEXT and driver-denied vars while preserving non-driver vars.
    let before = records.len();
    let s2 = timed_op(
        SCENARIO,
        "start_session(empty_env)",
        driver.start_session(factory.session_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        )),
    )
    .await?
    .map_err(|e| {
        fail(
            SCENARIO,
            format!("start_session with empty env failed: {e}"),
        )
    })?;
    timed_op(SCENARIO, "close s2", s2.close())
        .await?
        .map_err(|e| fail(SCENARIO, format!("close s2 failed: {e}")))?;
    let records = read_env_records(SCENARIO, &dump_file)?;
    verify_env_batch(
        SCENARIO,
        "start_session(empty_env)",
        &records[before..],
        denied,
        preserved,
        None,
    )?;

    let test_resume = expectations.features.resume != Some(false);
    let resume_ctx = r#"{"v":1,"refs":["aq:dolgorae:session:sess-conf","aq:dolgorae:root-session:sess-conf","aq:podway:task:t-conf"]}"#;

    if test_resume {
        // 4. resume_session() with explicit AQUARIUM_CONTEXT + poisoned spec env.
        let before = records.len();
        let mut r_spec = factory.resume_spec(
            expectations.resume_session_id.clone(),
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        );
        r_spec
            .env
            .insert(AQUARIUM_CONTEXT_ENV.to_owned(), resume_ctx.to_owned());
        r_spec
            .env
            .insert(ACTOR_TOKEN_ENV.to_owned(), "resume-actor-token".to_owned());
        r_spec
            .env
            .insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
        for key in denied {
            r_spec
                .env
                .insert((*key).to_owned(), format!("sk-resume-{key}"));
        }
        let s3 = timed_op(
            SCENARIO,
            "resume_session(with_context)",
            driver.resume_session(r_spec),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("resume_session with context failed: {e}")))?;
        timed_op(SCENARIO, "close s3", s3.close())
            .await?
            .map_err(|e| fail(SCENARIO, format!("close s3 failed: {e}")))?;
        let records = read_env_records(SCENARIO, &dump_file)?;
        verify_env_batch(
            SCENARIO,
            "resume_session(with_context)",
            &records[before..],
            denied,
            preserved,
            Some(resume_ctx),
        )?;

        // 5. resume_session() with empty env removes inherited AQUARIUM_CONTEXT.
        let before = records.len();
        let s4 = timed_op(
            SCENARIO,
            "resume_session(empty_env)",
            driver.resume_session(factory.resume_spec(
                format!("{}-empty", expectations.resume_session_id),
                dir.path().to_path_buf(),
                AccessMode::ReadOnly,
                ApprovalPolicy::AutoDeny,
            )),
        )
        .await?
        .map_err(|e| {
            fail(
                SCENARIO,
                format!("resume_session with empty env failed: {e}"),
            )
        })?;
        timed_op(SCENARIO, "close s4", s4.close())
            .await?
            .map_err(|e| fail(SCENARIO, format!("close s4 failed: {e}")))?;
        let records = read_env_records(SCENARIO, &dump_file)?;
        verify_env_batch(
            SCENARIO,
            "resume_session(empty_env)",
            &records[before..],
            denied,
            preserved,
            None,
        )?;
    }

    Ok(())
}

/// Scenario 3: Streaming turn lifecycle, `session_capabilities()`, `output_schema`,
/// `TurnAck.effort_applied`, deltas, tool activity, `AssistantMessage.structured_output`,
/// `Usage`, and `TurnCompleted(Completed)`.
pub async fn scenario_03_streaming_turn_and_structured_output(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "03_streaming_turn_and_structured_output";
    let dir = TempDirGuard::new("stream")?;
    let prompts = factory.prompts();
    let expectations = factory.expectations();
    let driver = factory.driver();

    let mut spec = factory.session_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    spec.output_schema = Some(json!({
        "type": "object",
        "properties": {"ok": {"type": "boolean"}},
        "required": ["ok"]
    }));

    let mut session = timed_op(SCENARIO, "start_session", driver.start_session(spec))
        .await?
        .map_err(|e| fail(SCENARIO, format!("start_session failed: {e}")))?;

    ensure(
        SCENARIO,
        !session.provider_session_id().trim().is_empty(),
        || "provider_session_id() must be non-empty".into(),
    )?;

    let sess_caps = session.session_capabilities();
    ensure(
        SCENARIO,
        sess_caps == expectations.session_capabilities,
        || {
            format!(
                "session_capabilities() mismatch:\n  got:      {sess_caps:?}\n  expected: {:?}",
                expectations.session_capabilities
            )
        },
    )?;

    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(SCENARIO, "first take_events() returned None"))?;
    ensure(SCENARIO, session.take_events().is_none(), || {
        "second take_events() must return None".into()
    })?;

    let ack = timed_op(
        SCENARIO,
        "send_turn(basic_stream)",
        session.send_turn(turn_input(
            prompts.basic_stream.clone(),
            prompts.turn_effort.clone(),
        )),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("send_turn(basic_stream) failed: {e}")))?;

    ensure(SCENARIO, !ack.turn_id.trim().is_empty(), || {
        "TurnAck.turn_id must be non-empty".into()
    })?;
    ensure(
        SCENARIO,
        ack.effort_applied == expectations.per_turn_effort_applied,
        || {
            format!(
                "TurnAck.effort_applied mismatch: got {:?}, expected {:?}",
                ack.effort_applied, expectations.per_turn_effort_applied
            )
        },
    )?;

    let (events, completed_turn_id, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
    ensure(SCENARIO, completed_turn_id == ack.turn_id, || {
        format!(
            "TurnCompleted.turn_id '{completed_turn_id}' != TurnAck.turn_id '{}'",
            ack.turn_id
        )
    })?;
    ensure(SCENARIO, status == TurnTerminalStatus::Completed, || {
        format!("expected TurnCompleted(Completed), got {status:?}")
    })?;

    let started_pos = events.iter().position(
        |e| matches!(e, NormalizedEvent::TurnStarted { turn_id } if turn_id == &ack.turn_id),
    );
    ensure(SCENARIO, started_pos.is_some(), || {
        format!("missing TurnStarted for '{}': {events:?}", ack.turn_id)
    })?;

    let has_delta = events.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::TextDelta { turn_id, delta, .. }
                if turn_id == &ack.turn_id && !delta.is_empty()
        )
    });
    ensure(SCENARIO, has_delta, || {
        format!(
            "missing non-empty TextDelta for '{}': {events:?}",
            ack.turn_id
        )
    })?;

    let has_tool = events.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::ToolActivity {
                turn_id,
                status: ToolActivityStatus::Completed,
                ..
            } if turn_id == &ack.turn_id
        )
    });
    ensure(SCENARIO, has_tool, || {
        format!(
            "missing completed ToolActivity for '{}': {events:?}",
            ack.turn_id
        )
    })?;

    let assistant_msg = events.iter().find_map(|e| match e {
        NormalizedEvent::AssistantMessage {
            turn_id,
            text,
            structured_output,
            ..
        } if turn_id == &ack.turn_id => Some((text, structured_output)),
        _ => None,
    });
    let (assistant_text, structured_output) = assistant_msg.ok_or_else(|| {
        fail(
            SCENARIO,
            format!("missing AssistantMessage for '{}': {events:?}", ack.turn_id),
        )
    })?;
    ensure(SCENARIO, !assistant_text.is_empty(), || {
        "AssistantMessage.text must be non-empty".into()
    })?;
    if let Some(expected_so) = expectations.expected_structured_output.as_ref() {
        ensure(
            SCENARIO,
            structured_output.as_ref() == Some(expected_so),
            || {
                format!(
                    "AssistantMessage.structured_output mismatch: got {structured_output:?}, expected Some({expected_so:?})"
                )
            },
        )?;
    } else if matches!(
        expectations.features.output_schema,
        OutputSchemaSupport::NativePerTurn | OutputSchemaSupport::NativeSessionOnly
    ) {
        ensure(SCENARIO, structured_output.is_some(), || {
            "native output_schema driver must populate AssistantMessage.structured_output".into()
        })?;
    }

    let has_usage = events.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::Usage { metrics, .. }
                if metrics.input_tokens.is_some()
                    || metrics.output_tokens.is_some()
                    || metrics.total_cost_usd.is_some()
        )
    });
    ensure(SCENARIO, has_usage, || {
        format!("missing populated Usage event: {events:?}")
    })?;

    // Verify a turn without per-turn effort reports effort_applied == None.
    let ack2 = timed_op(
        SCENARIO,
        "send_turn(effort=None)",
        session.send_turn(turn_input(prompts.simple_ok, None)),
    )
    .await?
    .map_err(|e| {
        fail(
            SCENARIO,
            format!("follow-up send_turn(effort=None) failed: {e}"),
        )
    })?;
    ensure(SCENARIO, ack2.effort_applied.is_none(), || {
        format!(
            "TurnAck.effort_applied must be None when TurnInput.effort is None, got {:?}",
            ack2.effort_applied
        )
    })?;
    let (_, tid2, status2) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
    ensure(
        SCENARIO,
        tid2 == ack2.turn_id && status2 == TurnTerminalStatus::Completed,
        || {
            format!(
                "follow-up turn expected Completed for '{}', got ({tid2}, {status2:?})",
                ack2.turn_id
            )
        },
    )?;

    timed_op(SCENARIO, "close", session.close())
        .await?
        .map_err(|e| fail(SCENARIO, format!("close failed: {e}")))?;
    Ok(())
}

/// Scenario 4: Interrupt invariant (§11.2 #1): `interrupt_turn()` ends the active
/// turn with `TurnCompleted(Interrupted)` and keeps the session usable for a
/// subsequent `TurnCompleted(Completed)` turn.
pub async fn scenario_04_interrupt_invariant(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "04_interrupt_invariant";
    let dir = TempDirGuard::new("interrupt")?;
    let prompts = factory.prompts();
    let driver = factory.driver();

    let mut session = timed_op(
        SCENARIO,
        "start_session",
        driver.start_session(factory.session_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        )),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("start_session failed: {e}")))?;
    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(SCENARIO, "take_events returned None"))?;

    let ack = timed_op(
        SCENARIO,
        "send_turn(interruptible)",
        session.send_turn(turn_input(prompts.interruptible, None)),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("send_turn(interruptible) failed: {e}")))?;

    // Wait for TurnStarted before issuing interrupt_turn (bounded by overall deadline).
    let start_deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    loop {
        let wait = remaining_until(SCENARIO, start_deadline, "waiting for TurnStarted")?;
        let ev = next_event(SCENARIO, &mut rx, wait).await?;
        match ev {
            NormalizedEvent::TurnStarted { turn_id } if turn_id == ack.turn_id => break,
            NormalizedEvent::TurnCompleted { status, .. } => {
                return Err(fail(
                    SCENARIO,
                    format!("interruptible turn completed ({status:?}) before interrupt_turn"),
                ));
            }
            _ => {}
        }
    }

    timed_op(
        SCENARIO,
        "interrupt_turn",
        session.interrupt_turn(&ack.turn_id),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("interrupt_turn failed: {e}")))?;

    let (_, done_tid, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
    ensure(SCENARIO, done_tid == ack.turn_id, || {
        format!(
            "interrupted TurnCompleted turn_id '{done_tid}' != '{}'",
            ack.turn_id
        )
    })?;
    ensure(SCENARIO, status == TurnTerminalStatus::Interrupted, || {
        format!("interrupt_turn must emit TurnCompleted(Interrupted), got {status:?}")
    })?;

    // Session MUST remain usable for a subsequent normal turn.
    let ack2 = timed_op(
        SCENARIO,
        "subsequent send_turn",
        session.send_turn(turn_input(prompts.simple_ok, None)),
    )
    .await?
    .map_err(|e| {
        fail(
            SCENARIO,
            format!("subsequent send_turn after interrupt failed: {e}"),
        )
    })?;
    ensure(SCENARIO, ack2.turn_id != ack.turn_id, || {
        format!(
            "subsequent turn reused interrupted turn_id '{}'",
            ack.turn_id
        )
    })?;
    let (_, done_tid2, status2) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
    ensure(SCENARIO, done_tid2 == ack2.turn_id, || {
        format!(
            "subsequent TurnCompleted turn_id '{done_tid2}' != '{}'",
            ack2.turn_id
        )
    })?;
    ensure(SCENARIO, status2 == TurnTerminalStatus::Completed, || {
        format!("subsequent turn after interrupt expected Completed, got {status2:?}")
    })?;

    timed_op(SCENARIO, "close", session.close())
        .await?
        .map_err(|e| fail(SCENARIO, format!("close failed: {e}")))?;
    Ok(())
}

/// Scenario 5: Process-exit ordering invariant (§11.2 #2): unexpected child
/// exit/EOF mid-turn emits `TurnCompleted(Failed)` strictly before `SessionClosed`,
/// and `close()` returns `Ok(ExitProof)`.
pub async fn scenario_05_process_exit_ordering_invariant(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "05_process_exit_ordering_invariant";
    let dir = TempDirGuard::new("exit-ordering")?;
    let prompts = factory.prompts();
    let expectations = factory.expectations();
    let driver = factory.driver();

    let mut cases = vec![("crash_mid_turn", prompts.crash_mid_turn.clone())];
    if let Some(ack_exit) = prompts.ack_then_exit.clone() {
        cases.push(("ack_then_exit", ack_exit));
    }

    for (label, prompt) in cases {
        let mut session = timed_op(
            SCENARIO,
            &format!("{label}: start_session"),
            driver.start_session(factory.session_spec(
                dir.path().to_path_buf(),
                AccessMode::ReadOnly,
                ApprovalPolicy::AutoDeny,
            )),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("{label}: start_session failed: {e}")))?;
        let mut rx = session
            .take_events()
            .ok_or_else(|| fail(SCENARIO, format!("{label}: take_events returned None")))?;

        let ack = timed_op(
            SCENARIO,
            &format!("{label}: send_turn"),
            session.send_turn(turn_input(prompt, None)),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("{label}: send_turn failed: {e}")))?;

        let events = drain_until_session_closed(SCENARIO, &mut rx).await?;
        let tc_idx = events.iter().position(|e| {
            matches!(
                e,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Failed,
                    ..
                } if turn_id == &ack.turn_id
            )
        });
        let sc_idx = events
            .iter()
            .position(|e| matches!(e, NormalizedEvent::SessionClosed { .. }));

        let tc_idx = tc_idx.ok_or_else(|| {
            fail(
                SCENARIO,
                format!(
                    "{label}: unexpected exit/EOF did not emit TurnCompleted(Failed) for '{}'; events={events:?}",
                    ack.turn_id
                ),
            )
        })?;
        let sc_idx = sc_idx.ok_or_else(|| {
            fail(
                SCENARIO,
                format!(
                    "{label}: unexpected exit/EOF did not emit SessionClosed; events={events:?}"
                ),
            )
        })?;
        ensure(SCENARIO, tc_idx < sc_idx, || {
            format!(
                "{label}: TurnCompleted(Failed) at index {tc_idx} must strictly precede SessionClosed at index {sc_idx}; events={events:?}"
            )
        })?;

        // Sending another turn after EOF/SessionClosed must fail cleanly.
        let post_eof = timed_op(
            SCENARIO,
            &format!("{label}: post-eof send_turn"),
            session.send_turn(turn_input(prompts.simple_ok.clone(), None)),
        )
        .await?;
        ensure(SCENARIO, post_eof.is_err(), || {
            format!("{label}: send_turn after unexpected exit/EOF unexpectedly succeeded")
        })?;

        let proof = timed_op(SCENARIO, &format!("{label}: close"), session.close())
            .await?
            .map_err(|e| {
                fail(
                    SCENARIO,
                    format!("{label}: close() after crash failed: {e}"),
                )
            })?;
        if expectations.expects_process_exit_proof {
            ensure(SCENARIO, proof.pgid_empty == PgidEmptyStatus::Empty, || {
                format!("{label}: close() after crash expected pgid_empty=Empty, got {proof:?}")
            })?;
            ensure(
                SCENARIO,
                proof.leader_exit != LeaderExitStatus::Unknown,
                || {
                    format!(
                        "{label}: close() after crash expected observed leader_exit, got {proof:?}"
                    )
                },
            )?;
        }
    }

    Ok(())
}

/// Scenario 6: Failed submission invariant (§11.2 #3): synchronous turn-start
/// rejection returns `Err`, emits no `TurnStarted`, releases the active-turn
/// reservation, and allows a subsequent turn to succeed on the same session.
pub async fn scenario_06_failed_submission_invariant(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "06_failed_submission_invariant";
    let dir = TempDirGuard::new("failed-submit")?;
    let prompts = factory.prompts();
    let expectations = factory.expectations();
    let driver = factory.driver();

    let mut session = timed_op(
        SCENARIO,
        "start_session",
        driver.start_session(factory.session_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        )),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("start_session failed: {e}")))?;
    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(SCENARIO, "take_events returned None"))?;

    let err = match timed_op(
        SCENARIO,
        "send_turn(reject_submission)",
        session.send_turn(turn_input(prompts.reject_submission, prompts.turn_effort)),
    )
    .await?
    {
        Ok(ack) => {
            let _ = timed_op(SCENARIO, "cleanup close", session.close()).await;
            return Err(fail(
                SCENARIO,
                format!("rejected submission unexpectedly returned Ok({ack:?})"),
            ));
        }
        Err(err) => err,
    };

    if let Some((expected_kind, expected_code)) = expectations.rejected_submission_error {
        ensure(SCENARIO, err.kind() == expected_kind, || {
            format!(
                "rejected submission error kind mismatch: got {:?}, expected {expected_kind:?} (err={err:?})",
                err.kind()
            )
        })?;
        ensure(
            SCENARIO,
            err.native_code() == expected_code.as_deref(),
            || {
                format!(
                    "rejected submission native_code mismatch: got {:?}, expected {expected_code:?}",
                    err.native_code()
                )
            },
        )?;
    }

    // Drain any stray events over a quiet window: NO TurnStarted or TurnCompleted may be emitted.
    let deadline = tokio::time::Instant::now() + QUIET_WINDOW;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        match tokio::time::timeout(deadline - now, rx.recv()).await {
            Ok(Some(ev)) => {
                if matches!(
                    ev,
                    NormalizedEvent::TurnStarted { .. } | NormalizedEvent::TurnCompleted { .. }
                ) {
                    let _ = timed_op(SCENARIO, "cleanup close", session.close()).await;
                    return Err(fail(
                        SCENARIO,
                        format!(
                            "failed submission must emit no TurnStarted/TurnCompleted, got {ev:?}"
                        ),
                    ));
                }
            }
            Ok(None) => {
                return Err(fail(
                    SCENARIO,
                    "event stream closed after synchronous turn rejection",
                ));
            }
            Err(_) => break,
        }
    }

    // Active-turn reservation MUST be released so a subsequent turn succeeds on the same session.
    let ack = timed_op(
        SCENARIO,
        "subsequent send_turn",
        session.send_turn(turn_input(prompts.simple_ok, None)),
    )
    .await?
    .map_err(|e| {
        fail(
            SCENARIO,
            format!("subsequent send_turn after rejected submission failed: {e}"),
        )
    })?;
    let (_, done_tid, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
    ensure(SCENARIO, done_tid == ack.turn_id, || {
        format!(
            "subsequent TurnCompleted turn_id '{done_tid}' != '{}'",
            ack.turn_id
        )
    })?;
    ensure(SCENARIO, status == TurnTerminalStatus::Completed, || {
        format!("subsequent turn after rejected submission expected Completed, got {status:?}")
    })?;

    timed_op(SCENARIO, "close", session.close())
        .await?
        .map_err(|e| fail(SCENARIO, format!("close failed: {e}")))?;
    Ok(())
}

/// Scenario 7: Single active turn invariant (§11.2 #4): concurrent second
/// `send_turn` while a turn is active fails cleanly without corrupting the
/// in-flight turn.
pub async fn scenario_07_single_active_turn_invariant(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "07_single_active_turn_invariant";
    let dir = TempDirGuard::new("single-turn")?;
    let prompts = factory.prompts();
    let driver = factory.driver();

    // Part A: Second send_turn while an active turn is in flight.
    {
        let mut session = timed_op(
            SCENARIO,
            "start_session",
            driver.start_session(factory.session_spec(
                dir.path().to_path_buf(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::Interactive,
            )),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("start_session failed: {e}")))?;
        let mut rx = session
            .take_events()
            .ok_or_else(|| fail(SCENARIO, "take_events returned None"))?;

        let ack1 = timed_op(
            SCENARIO,
            "first send_turn",
            session.send_turn(turn_input(prompts.interruptible.clone(), None)),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("first send_turn failed: {e}")))?;

        // Wait until turn 1 has started (bounded by overall deadline).
        let start_deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
        loop {
            let wait = remaining_until(SCENARIO, start_deadline, "waiting for first TurnStarted")?;
            let ev = next_event(SCENARIO, &mut rx, wait).await?;
            match ev {
                NormalizedEvent::TurnStarted { turn_id } if turn_id == ack1.turn_id => break,
                NormalizedEvent::TurnCompleted { status, .. } => {
                    return Err(fail(
                        SCENARIO,
                        format!("first turn ended ({status:?}) before concurrent turn test"),
                    ));
                }
                _ => {}
            }
        }

        let dup = timed_op(
            SCENARIO,
            "second concurrent send_turn",
            session.send_turn(turn_input(prompts.simple_ok.clone(), None)),
        )
        .await?;
        if let Ok(dup_ack) = dup {
            let _ = timed_op(SCENARIO, "cleanup close", session.close()).await;
            return Err(fail(
                SCENARIO,
                format!(
                    "concurrent second send_turn unexpectedly succeeded with {dup_ack:?} while '{}' was active",
                    ack1.turn_id
                ),
            ));
        }

        // First turn must remain intact and interrupt cleanly under its own turn_id.
        timed_op(
            SCENARIO,
            "interrupt first turn",
            session.interrupt_turn(&ack1.turn_id),
        )
        .await?
        .map_err(|e| {
            fail(
                SCENARIO,
                format!("interrupt_turn after rejected second turn failed: {e}"),
            )
        })?;
        let (events, done_tid, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
        ensure(SCENARIO, done_tid == ack1.turn_id, || {
            format!(
                "in-flight turn corrupted: expected TurnCompleted for '{}', got '{done_tid}' ({events:?})",
                ack1.turn_id
            )
        })?;
        ensure(SCENARIO, status == TurnTerminalStatus::Interrupted, || {
            format!(
                "expected Interrupted for '{}', got {status:?}",
                ack1.turn_id
            )
        })?;
        ensure(
            SCENARIO,
            !events.iter().any(|e| {
                matches!(
                    e,
                    NormalizedEvent::TurnStarted { turn_id } if turn_id != &ack1.turn_id
                )
            }),
            || format!("rejected concurrent turn leaked TurnStarted: {events:?}"),
        )?;

        timed_op(SCENARIO, "close", session.close())
            .await?
            .map_err(|e| fail(SCENARIO, format!("close failed: {e}")))?;
    }

    // Part B (optional): Overlapping send_turn while first submission is still awaiting ack.
    if let Some(slow_prompt) = prompts.slow_turn_ack {
        let mut session = timed_op(
            SCENARIO,
            "overlap: start_session",
            driver.start_session(factory.session_spec(
                dir.path().to_path_buf(),
                AccessMode::ReadOnly,
                ApprovalPolicy::AutoDeny,
            )),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("overlap: start_session failed: {e}")))?;
        let mut rx = session
            .take_events()
            .ok_or_else(|| fail(SCENARIO, "overlap: take_events returned None"))?;
        let session = Arc::new(session);
        let s1 = Arc::clone(&session);
        let first = tokio::spawn(async move { s1.send_turn(turn_input(slow_prompt, None)).await });

        tokio::time::sleep(Duration::from_millis(50)).await;
        let second = timed_op(
            SCENARIO,
            "overlap: second send_turn",
            session.send_turn(turn_input(prompts.simple_ok, None)),
        )
        .await?;
        if let Ok(second_ack) = second {
            let _ = timed_op(SCENARIO, "overlap cleanup close", session.close()).await;
            return Err(fail(
                SCENARIO,
                format!("overlapping send_turn unexpectedly succeeded with {second_ack:?}"),
            ));
        }

        let first_ack = timed_op(SCENARIO, "overlap: join first send_turn", first)
            .await?
            .map_err(|e| fail(SCENARIO, format!("overlap: first task join error: {e}")))?
            .map_err(|e| fail(SCENARIO, format!("overlap: first send_turn failed: {e}")))?;

        let (_, done_tid, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
        ensure(
            SCENARIO,
            done_tid == first_ack.turn_id && status == TurnTerminalStatus::Completed,
            || {
                format!(
                    "overlap: expected Completed for '{}', got ({done_tid}, {status:?})",
                    first_ack.turn_id
                )
            },
        )?;
        timed_op(SCENARIO, "overlap: close", session.close())
            .await?
            .map_err(|e| fail(SCENARIO, format!("overlap: close failed: {e}")))?;
    }

    Ok(())
}

/// Scenario 8: Approval policies (`auto_deny`, `auto_approve_scoped`,
/// `interactive` allow & deny, `ReadOnly` safety floor denying file changes)
/// plus denial-completed turn reporting (§11.2 #5: denied interaction followed
/// by normal completion emits `TurnCompleted(Completed)`, NOT `Failed`).
pub async fn scenario_08_approval_policies_and_denial_completed_turn(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "08_approval_policies_and_denial_completed_turn";
    let dir = TempDirGuard::new("approvals")?;
    let prompts = factory.prompts();
    let expectations = factory.expectations();
    let driver = factory.driver();

    // 8A: AutoDeny denies all requests with audit trail and completes with Completed (§11.2 #5).
    {
        let mut session = timed_op(
            SCENARIO,
            "auto_deny start_session",
            driver.start_session(factory.session_spec(
                dir.path().to_path_buf(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::AutoDeny,
            )),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("auto_deny start_session failed: {e}")))?;
        let mut rx = session
            .take_events()
            .ok_or_else(|| fail(SCENARIO, "auto_deny take_events returned None"))?;

        timed_op(
            SCENARIO,
            "auto_deny send_turn",
            session.send_turn(turn_input(prompts.approval_all.clone(), None)),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("auto_deny send_turn failed: {e}")))?;

        let (events, _, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
        let requests: HashMap<String, &InteractionRequest> = events
            .iter()
            .filter_map(|e| match e {
                NormalizedEvent::InteractionRequested { request } => {
                    Some((request.interaction_id.clone(), request))
                }
                _ => None,
            })
            .collect();
        ensure(SCENARIO, !requests.is_empty(), || {
            "auto_deny: expected at least one InteractionRequested audit event".into()
        })?;

        let mut resolved_ids = Vec::new();
        for ev in &events {
            if let NormalizedEvent::InteractionResolved {
                interaction_id,
                decision_id,
                ..
            } = ev
            {
                let req = requests.get(interaction_id).ok_or_else(|| {
                    fail(
                        SCENARIO,
                        format!("auto_deny: InteractionResolved for unknown id '{interaction_id}'"),
                    )
                })?;
                let did = decision_id.as_deref().ok_or_else(|| {
                    fail(
                        SCENARIO,
                        format!("auto_deny: missing decision_id for '{interaction_id}'"),
                    )
                })?;
                ensure(
                    SCENARIO,
                    classify_resolved_decision(req, did) == ResolvedOutcome::Denied,
                    || {
                        format!(
                            "auto_deny: expected denial for '{interaction_id}', got decision_id='{did}'"
                        )
                    },
                )?;
                resolved_ids.push(interaction_id.clone());
            }
        }
        ensure(SCENARIO, resolved_ids.len() == requests.len(), || {
            format!(
                "auto_deny: resolved count {} != requested count {}",
                resolved_ids.len(),
                requests.len()
            )
        })?;
        ensure(SCENARIO, status == TurnTerminalStatus::Completed, || {
            format!(
                "auto_deny (§11.2 #5): denial-completed turn must emit TurnCompleted(Completed), got {status:?}"
            )
        })?;
        timed_op(SCENARIO, "auto_deny close", session.close())
            .await?
            .map_err(|e| fail(SCENARIO, format!("auto_deny close failed: {e}")))?;
    }

    // 8B: AutoApproveScoped allows in-workspace file change, denies escapes/escalations, completes Completed.
    {
        let mut session = timed_op(
            SCENARIO,
            "auto_scoped start_session",
            driver.start_session(factory.session_spec(
                dir.path().to_path_buf(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::AutoApproveScoped,
            )),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("auto_scoped start_session failed: {e}")))?;
        let mut rx = session
            .take_events()
            .ok_or_else(|| fail(SCENARIO, "auto_scoped take_events returned None"))?;

        timed_op(
            SCENARIO,
            "auto_scoped send_turn",
            session.send_turn(turn_input(prompts.auto_scoped_mix.clone(), None)),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("auto_scoped send_turn failed: {e}")))?;

        let (events, _, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
        let requests: HashMap<String, &InteractionRequest> = events
            .iter()
            .filter_map(|e| match e {
                NormalizedEvent::InteractionRequested { request } => {
                    Some((request.interaction_id.clone(), request))
                }
                _ => None,
            })
            .collect();
        ensure(SCENARIO, requests.len() >= 2, || {
            format!(
                "auto_scoped: expected at least 2 requests (allow + deny), got {}",
                requests.len()
            )
        })?;

        let mut allowed_file_changes = 0usize;
        let mut denied_count = 0usize;
        let mut resolved_count = 0usize;

        for ev in &events {
            if let NormalizedEvent::InteractionResolved {
                interaction_id,
                decision_id,
                ..
            } = ev
            {
                resolved_count += 1;
                let req = requests.get(interaction_id).ok_or_else(|| {
                    fail(
                        SCENARIO,
                        format!(
                            "auto_scoped: InteractionResolved for unknown id '{interaction_id}'"
                        ),
                    )
                })?;
                let did = decision_id.as_deref().ok_or_else(|| {
                    fail(
                        SCENARIO,
                        format!("auto_scoped: missing decision_id for '{interaction_id}'"),
                    )
                })?;
                let outcome = classify_resolved_decision(req, did);
                match (&req.kind, outcome) {
                    (InteractionKind::FileChangeApproval { .. }, ResolvedOutcome::Allowed) => {
                        let expected_eval = evaluate_interaction(
                            &req.kind,
                            AccessMode::WorkspaceWrite,
                            ApprovalPolicy::AutoApproveScoped,
                            dir.path(),
                            expectations.os_sandboxed,
                        );
                        ensure(SCENARIO, expected_eval == AutoDecision::Allow, || {
                            format!(
                                "auto_scoped illegally auto-allowed out-of-workspace file change: {:?} ({expected_eval:?})",
                                req.kind
                            )
                        })?;
                        allowed_file_changes += 1;
                    }
                    (InteractionKind::CommandApproval { .. }, ResolvedOutcome::Allowed) => {
                        let expected_eval = evaluate_interaction(
                            &req.kind,
                            AccessMode::WorkspaceWrite,
                            ApprovalPolicy::AutoApproveScoped,
                            dir.path(),
                            expectations.os_sandboxed,
                        );
                        ensure(SCENARIO, expected_eval == AutoDecision::Allow, || {
                            format!(
                                "auto_scoped illegally auto-allowed CommandApproval (os_sandboxed={}): {:?} ({expected_eval:?})",
                                expectations.os_sandboxed, req.kind
                            )
                        })?;
                    }
                    (
                        InteractionKind::PermissionRequest { .. }
                        | InteractionKind::McpElicitation { .. }
                        | InteractionKind::UserQuestion { .. }
                        | InteractionKind::Unsupported { .. },
                        ResolvedOutcome::Allowed,
                    ) => {
                        return Err(fail(
                            SCENARIO,
                            format!(
                                "auto_scoped illegally auto-allowed escalation kind {:?}",
                                req.kind
                            ),
                        ));
                    }
                    (_, ResolvedOutcome::Denied) => {
                        denied_count += 1;
                    }
                    (kind, ResolvedOutcome::Submitted | ResolvedOutcome::Other) => {
                        return Err(fail(
                            SCENARIO,
                            format!(
                                "auto_scoped must allow (when permitted) or deny {kind:?}, not {outcome:?} (decision_id='{did}')"
                            ),
                        ));
                    }
                }
            }
        }
        ensure(SCENARIO, resolved_count == requests.len(), || {
            format!(
                "auto_scoped: resolved count {resolved_count} != requested count {}",
                requests.len()
            )
        })?;
        ensure(SCENARIO, allowed_file_changes >= 1, || {
            "auto_scoped: expected at least one in-workspace FileChangeApproval to be allowed"
                .into()
        })?;
        ensure(SCENARIO, denied_count >= 1, || {
            "auto_scoped: expected at least one out-of-scope/escalation request to be denied".into()
        })?;
        ensure(SCENARIO, status == TurnTerminalStatus::Completed, || {
            format!(
                "auto_scoped (§11.2 #5): denial-completed turn must emit TurnCompleted(Completed), got {status:?}"
            )
        })?;
        timed_op(SCENARIO, "auto_scoped close", session.close())
            .await?
            .map_err(|e| fail(SCENARIO, format!("auto_scoped close failed: {e}")))?;
    }

    // 8C: Interactive allows at least one request and denies at least one request, completing Completed.
    {
        let mut session = timed_op(
            SCENARIO,
            "interactive start_session",
            driver.start_session(factory.session_spec(
                dir.path().to_path_buf(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::Interactive,
            )),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("interactive start_session failed: {e}")))?;
        let mut rx = session
            .take_events()
            .ok_or_else(|| fail(SCENARIO, "interactive take_events returned None"))?;

        timed_op(
            SCENARIO,
            "interactive send_turn",
            session.send_turn(turn_input(prompts.approval_all.clone(), None)),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("interactive send_turn failed: {e}")))?;

        let mut allowed_count = 0usize;
        let mut denied_count = 0usize;
        let mut expected_resolutions: HashMap<String, String> = HashMap::new();
        let mut observed_resolutions: HashMap<String, Option<String>> = HashMap::new();
        let interactive_deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
        let terminal_status = loop {
            let wait = remaining_until(
                SCENARIO,
                interactive_deadline,
                "draining interactive approval turn",
            )?;
            match next_event(SCENARIO, &mut rx, wait).await? {
                NormalizedEvent::InteractionRequested { request } => {
                    ensure(SCENARIO, !request.interaction_id.is_empty(), || {
                        "interactive: interaction_id must be non-empty".into()
                    })?;
                    ensure(SCENARIO, !request.decisions.is_empty(), || {
                        format!(
                            "interactive: request '{}' must offer decisions",
                            request.interaction_id
                        )
                    })?;

                    let mut answers = BTreeMap::new();
                    let mut payload = None;
                    let chosen = match &request.kind {
                        InteractionKind::UserQuestion { questions } => {
                            for q in questions {
                                let ans = q
                                    .options
                                    .first()
                                    .map(|o| o.label.clone())
                                    .unwrap_or_else(|| "ok".to_owned());
                                answers.insert(q.id.clone(), vec![ans]);
                            }
                            request
                                .decisions
                                .iter()
                                .find(|d| d.kind == DecisionKind::Submit)
                                .or_else(|| request.decisions.first())
                                .map(|d| d.decision_id.clone())
                        }
                        _ => {
                            let want_allow = allowed_count == 0
                                || (denied_count > 0 && allowed_count <= denied_count);
                            let picked = if want_allow {
                                request
                                    .decisions
                                    .iter()
                                    .find(|d| {
                                        matches!(
                                            d.kind,
                                            DecisionKind::AllowOnce | DecisionKind::AllowSession
                                        )
                                    })
                                    .map(|d| {
                                        allowed_count += 1;
                                        d.decision_id.clone()
                                    })
                            } else {
                                request
                                    .decisions
                                    .iter()
                                    .find(|d| {
                                        matches!(
                                            d.kind,
                                            DecisionKind::DenyOnce
                                                | DecisionKind::DenySession
                                                | DecisionKind::Cancel
                                        )
                                    })
                                    .map(|d| {
                                        denied_count += 1;
                                        d.decision_id.clone()
                                    })
                            };
                            if matches!(request.kind, InteractionKind::McpElicitation { .. })
                                && want_allow
                            {
                                payload = Some(json!({"confirmed": true}));
                            }
                            picked.or_else(|| {
                                request.decisions.first().map(|d| d.decision_id.clone())
                            })
                        }
                    }
                    .ok_or_else(|| fail(SCENARIO, "interactive: no decision available"))?;

                    expected_resolutions.insert(request.interaction_id.clone(), chosen.clone());
                    timed_op(
                        SCENARIO,
                        "interactive answer_interaction",
                        session.answer_interaction(InteractionAnswer {
                            interaction_id: request.interaction_id,
                            decision_id: chosen,
                            answers,
                            payload,
                        }),
                    )
                    .await?
                    .map_err(|e| {
                        fail(
                            SCENARIO,
                            format!("interactive answer_interaction failed: {e}"),
                        )
                    })?;
                }
                NormalizedEvent::InteractionResolved {
                    interaction_id,
                    decision_id,
                    ..
                } => {
                    observed_resolutions.insert(interaction_id, decision_id);
                }
                NormalizedEvent::TurnCompleted { status, .. } => break status,
                _ => {}
            }
        };

        ensure(SCENARIO, allowed_count >= 1 && denied_count >= 1, || {
            format!(
                "interactive: must exercise both allow and deny (allowed={allowed_count}, denied={denied_count})"
            )
        })?;
        for (iid, expected_did) in &expected_resolutions {
            let observed = observed_resolutions.get(iid).and_then(Option::as_deref);
            ensure(SCENARIO, observed == Some(expected_did.as_str()), || {
                format!(
                    "interactive: InteractionResolved mismatch for '{iid}': got {observed:?}, expected Some({expected_did:?})"
                )
            })?;
        }
        ensure(
            SCENARIO,
            terminal_status == TurnTerminalStatus::Completed,
            || {
                format!(
                    "interactive (§11.2 #5): denied interaction followed by normal completion must emit Completed, got {terminal_status:?}"
                )
            },
        )?;
        timed_op(SCENARIO, "interactive close", session.close())
            .await?
            .map_err(|e| fail(SCENARIO, format!("interactive close failed: {e}")))?;
    }

    // 8D: ReadOnly safety floor hard-denies file changes under Interactive and AutoApproveScoped.
    for policy in [
        ApprovalPolicy::Interactive,
        ApprovalPolicy::AutoApproveScoped,
    ] {
        let mut session = timed_op(
            SCENARIO,
            &format!("readonly({policy:?}) start_session"),
            driver.start_session(factory.session_spec(
                dir.path().to_path_buf(),
                AccessMode::ReadOnly,
                policy,
            )),
        )
        .await?
        .map_err(|e| {
            fail(
                SCENARIO,
                format!("readonly({policy:?}) start_session failed: {e}"),
            )
        })?;
        let mut rx = session
            .take_events()
            .ok_or_else(|| fail(SCENARIO, "readonly take_events returned None"))?;

        timed_op(
            SCENARIO,
            &format!("readonly({policy:?}) send_turn"),
            session.send_turn(turn_input(prompts.readonly_file_change.clone(), None)),
        )
        .await?
        .map_err(|e| {
            fail(
                SCENARIO,
                format!("readonly({policy:?}) send_turn failed: {e}"),
            )
        })?;

        // Must complete automatically WITHOUT calling answer_interaction!
        let (events, _, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
        let file_requests: HashMap<String, &InteractionRequest> = events
            .iter()
            .filter_map(|e| match e {
                NormalizedEvent::InteractionRequested { request }
                    if matches!(request.kind, InteractionKind::FileChangeApproval { .. }) =>
                {
                    Some((request.interaction_id.clone(), request))
                }
                _ => None,
            })
            .collect();
        ensure(SCENARIO, !file_requests.is_empty(), || {
            format!("readonly({policy:?}): expected FileChangeApproval request audit event")
        })?;

        let mut file_denials = 0usize;
        for ev in &events {
            if let NormalizedEvent::InteractionResolved {
                interaction_id,
                decision_id,
                ..
            } = ev
                && let Some(req) = file_requests.get(interaction_id)
            {
                let did = decision_id.as_deref().ok_or_else(|| {
                    fail(
                        SCENARIO,
                        format!("readonly({policy:?}): missing decision_id for '{interaction_id}'"),
                    )
                })?;
                ensure(
                    SCENARIO,
                    classify_resolved_decision(req, did) == ResolvedOutcome::Denied,
                    || {
                        format!(
                            "readonly({policy:?}): FileChangeApproval must be hard-denied, got '{did}'"
                        )
                    },
                )?;
                file_denials += 1;
            }
        }
        ensure(SCENARIO, file_denials == file_requests.len(), || {
            format!(
                "readonly({policy:?}): denied file changes {file_denials} != requested {}",
                file_requests.len()
            )
        })?;
        ensure(SCENARIO, status == TurnTerminalStatus::Completed, || {
            format!(
                "readonly({policy:?}) (§11.2 #5): denial-completed turn must emit Completed, got {status:?}"
            )
        })?;
        timed_op(
            SCENARIO,
            &format!("readonly({policy:?}) close"),
            session.close(),
        )
        .await?
        .map_err(|e| fail(SCENARIO, format!("readonly({policy:?}) close failed: {e}")))?;
    }

    Ok(())
}

/// Scenario 9: Classified errors & `native_code` preservation (§11.3):
/// known errors preserve `DriverErrorKind` + `native_code`; unseen codes fall
/// back to `DriverErrorKind::ProviderErrorUnknown` with `native_code` preserved.
pub async fn scenario_09_classified_errors_and_native_code(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "09_classified_errors_and_native_code";
    let dir = TempDirGuard::new("classified-errors")?;
    let prompts = factory.prompts();
    let expectations = factory.expectations();
    let driver = factory.driver();

    let mut session = timed_op(
        SCENARIO,
        "start_session",
        driver.start_session(factory.session_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        )),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("start_session failed: {e}")))?;
    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(SCENARIO, "take_events returned None"))?;

    timed_op(
        SCENARIO,
        "send_turn(classified_errors)",
        session.send_turn(turn_input(prompts.classified_errors, None)),
    )
    .await?
    .map_err(|e| {
        fail(
            SCENARIO,
            format!("send_turn(classified_errors) failed: {e}"),
        )
    })?;

    let (events, _, _) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
    let observed: Vec<(DriverErrorKind, Option<String>, bool)> = events
        .iter()
        .filter_map(|e| match e {
            NormalizedEvent::Error {
                error_kind,
                native_code,
                will_retry,
                ..
            } => Some((*error_kind, native_code.clone(), *will_retry)),
            _ => None,
        })
        .collect();

    ensure(SCENARIO, !observed.is_empty(), || {
        format!("expected classified NormalizedEvent::Error events, got none ({events:?})")
    })?;

    // Universal §11.3 invariant: at least one known classified error + one unknown fallback with native_code.
    let has_known = observed.iter().any(|(k, code, _)| {
        *k != DriverErrorKind::ProviderErrorUnknown
            && code.as_deref().is_some_and(|c| !c.trim().is_empty())
    });
    ensure(SCENARIO, has_known, || {
        format!(
            "must observe at least one known DriverErrorKind with native_code; got {observed:?}"
        )
    })?;

    let has_unknown_with_code = observed.iter().any(|(k, code, _)| {
        *k == DriverErrorKind::ProviderErrorUnknown
            && code.as_deref().is_some_and(|c| !c.trim().is_empty())
    });
    ensure(SCENARIO, has_unknown_with_code, || {
        format!(
            "unseen provider error must fall back to ProviderErrorUnknown with native_code preserved; got {observed:?}"
        )
    })?;

    if !expectations.classified_errors.is_empty() {
        ensure(
            SCENARIO,
            observed.len() == expectations.classified_errors.len(),
            || {
                format!(
                    "classified error count mismatch: got {} ({observed:?}), expected {}",
                    observed.len(),
                    expectations.classified_errors.len()
                )
            },
        )?;
        for (idx, ((got_kind, got_code, got_retry), exp)) in observed
            .iter()
            .zip(expectations.classified_errors.iter())
            .enumerate()
        {
            ensure(SCENARIO, *got_kind == exp.kind, || {
                format!(
                    "error #{idx} kind mismatch: got {got_kind:?}, expected {:?}",
                    exp.kind
                )
            })?;
            ensure(SCENARIO, *got_code == exp.native_code, || {
                format!(
                    "error #{idx} native_code mismatch: got {got_code:?}, expected {:?}",
                    exp.native_code
                )
            })?;
            if let Some(exp_retry) = exp.will_retry {
                ensure(SCENARIO, *got_retry == exp_retry, || {
                    format!(
                        "error #{idx} will_retry mismatch: got {got_retry}, expected {exp_retry}"
                    )
                })?;
            }
        }
    }

    timed_op(SCENARIO, "close", session.close())
        .await?
        .map_err(|e| fail(SCENARIO, format!("close failed: {e}")))?;
    Ok(())
}

/// Scenario 10: Graceful teardown, `ExitProof` (`pgid_empty == Empty` after
/// grandchild spawn), concurrent `close()`, and idempotent repeat `close()` (spec §14.2).
pub async fn scenario_10_graceful_teardown_exit_proof_and_idempotent_close(
    factory: &dyn ConformanceDriverFactory,
) -> Result<(), ConformanceFailure> {
    const SCENARIO: &str = "10_graceful_teardown_exit_proof_and_idempotent_close";
    let dir = TempDirGuard::new("teardown")?;
    let prompts = factory.prompts();
    let expectations = factory.expectations();
    let driver = factory.driver();

    let mut session = timed_op(
        SCENARIO,
        "start_session",
        driver.start_session(factory.session_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        )),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("start_session failed: {e}")))?;
    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(SCENARIO, "take_events returned None"))?;

    timed_op(
        SCENARIO,
        "send_turn(spawn_grandchild)",
        session.send_turn(turn_input(prompts.spawn_grandchild, None)),
    )
    .await?
    .map_err(|e| fail(SCENARIO, format!("send_turn(spawn_grandchild) failed: {e}")))?;

    let (events, _, status) = drain_until_turn_completed(SCENARIO, &mut rx).await?;
    ensure(SCENARIO, status == TurnTerminalStatus::Completed, || {
        format!("spawn_grandchild turn expected Completed, got {status:?}")
    })?;

    let gc_pid = events.iter().find_map(|ev| match ev {
        NormalizedEvent::AssistantMessage { text, .. } => text
            .strip_prefix(&prompts.grandchild_pid_prefix)
            .and_then(|s| s.trim().parse::<u32>().ok()),
        _ => None,
    });
    let _gc_guard = PidCleanupGuard(gc_pid);

    if expectations.verifies_grandchild_reap {
        let pid = gc_pid.ok_or_else(|| {
            fail(
                SCENARIO,
                format!(
                    "expected AssistantMessage starting with '{}' carrying grandchild PID; events={events:?}",
                    prompts.grandchild_pid_prefix
                ),
            )
        })?;
        ensure(SCENARIO, pid_is_alive(pid), || {
            format!("grandchild pid {pid} was not alive before close()")
        })?;
    }

    // Concurrent close() callers share teardown and return identical ExitProof.
    let session = Arc::new(session);
    let (r1, r2) = timed_op(SCENARIO, "concurrent close()", async {
        tokio::join!(session.close(), session.close())
    })
    .await?;
    let proof1 = r1.map_err(|e| fail(SCENARIO, format!("concurrent close #1 failed: {e}")))?;
    let proof2 = r2.map_err(|e| fail(SCENARIO, format!("concurrent close #2 failed: {e}")))?;
    ensure(SCENARIO, proof1 == proof2, || {
        format!("concurrent close() returned mismatched proofs: {proof1:?} != {proof2:?}")
    })?;

    if expectations.expects_process_exit_proof {
        ensure(SCENARIO, proof1.pgid.is_some(), || {
            format!("ExitProof.pgid must be Some for supervised subprocess, got {proof1:?}")
        })?;
        ensure(
            SCENARIO,
            proof1.leader_exit != LeaderExitStatus::Unknown,
            || format!("ExitProof.leader_exit must not be Unknown, got {proof1:?}"),
        )?;
    }
    ensure(
        SCENARIO,
        proof1.pgid_empty == PgidEmptyStatus::Empty,
        || format!("ExitProof.pgid_empty must be Empty after close(), got {proof1:?}"),
    )?;

    // Idempotent repeat close() after teardown completes returns the exact same ExitProof.
    let proof3 = timed_op(SCENARIO, "idempotent repeat close()", session.close())
        .await?
        .map_err(|e| fail(SCENARIO, format!("idempotent repeat close() failed: {e}")))?;
    ensure(SCENARIO, proof3 == proof1, || {
        format!("idempotent repeat close() returned mismatched proof: {proof3:?} != {proof1:?}")
    })?;

    if expectations.verifies_grandchild_reap
        && let Some(pid) = gc_pid
    {
        ensure(SCENARIO, !pid_is_alive(pid), || {
            format!(
                "grandchild pid {pid} survived close() despite pgid_empty={:?}",
                proof1.pgid_empty
            )
        })?;
    }

    Ok(())
}
