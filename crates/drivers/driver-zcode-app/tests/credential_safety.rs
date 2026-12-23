//! The Coding Plan key: which login is accepted, how every failure stops the session, and proof
//! that a canary key appears nowhere except in the reply that carries it.

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use dolgorae_spi::{
    AgentDriver, DriverError, DriverErrorKind, NormalizedEvent, TurnTerminalStatus,
};
use driver_zcode_app::{MINIMUM_VERSION, ZcodeAppDriver, ZcodeInstall};
use serde_json::{Value, json};
use support::{
    CANARY, FakeInstall, Live, PLAN_ENTRY, answer_text, resume_spec, session_spec, test_file, turn,
};
use tracing_subscriber::util::SubscriberInitExt;

async fn start_error(driver: &ZcodeAppDriver, fake: &FakeInstall) -> DriverError {
    match driver.start_session(session_spec(fake.workspace())).await {
        Ok(_) => panic!("the session started"),
        Err(err) => err,
    }
}

/// Every credential failure is an `Auth` error with a fixed code and no secret in its text.
fn assert_auth(err: &DriverError, code: &str) {
    assert_eq!(err.kind(), DriverErrorKind::Auth, "{err}");
    assert_eq!(err.native_code(), Some(code), "{err}");
    assert!(!format!("{err} {err:?}").contains(CANARY), "{err:?}");
}

#[tokio::test]
async fn unsigned_bundle_is_refused_unless_the_test_switch_is_set() {
    let fake = FakeInstall::new();
    let overridden = ZcodeInstall {
        bin: Some(test_file("fake_zcode_app.py")),
        ..fake.install()
    };
    // The probe runs the launched program, so it needs a checked bundle or a trusted override.
    let refused = ZcodeAppDriver::with_install(fake.install())
        .probe()
        .await
        .expect("a probe never fails");
    assert!(!refused.available);
    assert_eq!(refused.minimum_version.as_deref(), MINIMUM_VERSION);
    let reason = refused.unavailable_reason.expect("reason");
    assert!(reason.contains("code signature check"), "{reason}");
    let probed = ZcodeAppDriver::with_install(overridden.clone())
        .probe()
        .await;
    assert!(probed.expect("probe of the override").available);

    for stored in [CANARY, "enc:v2:os:stored"] {
        fake.store_key(stored);
        for install in [fake.install(), overridden.clone()] {
            let driver = ZcodeAppDriver::with_install(install);
            let start = start_error(&driver, &fake).await;
            let resume = driver
                .resume_session(resume_spec("session-1", fake.workspace()))
                .await
                .err()
                .expect("the session resumed");
            for err in [start, resume] {
                assert_auth(&err, "signature_check_failed");
                assert!(err.to_string().contains("code signature check"), "{err}");
            }
        }
    }
    assert!(fake.records().is_empty(), "nothing from the bundle ran");

    // The same installation works with the switch, so the signature was the only problem.
    fake.store_key(CANARY);
    let live = Live::start(&fake.driver(), session_spec(fake.workspace())).await;
    live.close().await;
}

#[tokio::test]
async fn every_unusable_login_stops_the_session_before_the_app_server_starts() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let plan = |family: &str, kind: &str| {
        json!({
            "providerFamilyDomain": family,
            "providerFamilyConnectionSelections": {"zai": {"kind": kind}},
        })
    };
    let plan_settings = plan("zai", "individual-coding-plan");

    for (settings, code) in [
        (json!({}), "login_required"),
        (json!("text"), "login_unreadable"),
        (plan("zai", "usage_billed"), "unsupported_connection"),
        (plan("zai", "team-coding-plan"), "unsupported_connection"),
        (
            plan("bigmodel", "individual-coding-plan"),
            "unsupported_connection",
        ),
    ] {
        fake.write_settings(&settings);
        assert_auth(&start_error(&driver, &fake).await, code);
    }
    assert!(fake.records().is_empty(), "no ZCode process may start");
    fake.write_settings(&plan_settings);

    let second = PLAN_ENTRY.replace("me%40", "other%40");
    for (credentials, code) in [
        (json!({}), "login_required"),
        (json!([CANARY]), "login_unreadable"),
        (
            json!({PLAN_ENTRY: CANARY, second.as_str(): CANARY}),
            "credential_ambiguous",
        ),
        (json!({PLAN_ENTRY: ""}), "credential_unusable"),
        (
            json!({PLAN_ENTRY: format!("enc:v1:{CANARY}")}),
            "credential_format_unsupported",
        ),
        (
            json!({PLAN_ENTRY: format!("enc:v2:env:{CANARY}")}),
            "credential_format_unsupported",
        ),
        (
            json!({PLAN_ENTRY: format!("enc:v9:{CANARY}")}),
            "credential_format_unsupported",
        ),
    ] {
        fake.write_credentials(&credentials);
        assert_auth(&start_error(&driver, &fake).await, code);
    }

    std::fs::remove_file(fake.home().join(".zcode/v2/setting.json")).expect("log out");
    assert_auth(&start_error(&driver, &fake).await, "login_required");
    assert!(!fake.has_app_server());
}

#[tokio::test]
async fn every_helper_failure_has_one_fixed_text() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    fake.store_key("enc:v2:os:stored");
    let mut texts = Vec::new();
    for exit in [10, 11, 12, 13, 14, 1] {
        // A failing helper may print anything, including the key.
        fake.configure(json!({"helper": {"exit": exit, "key": CANARY, "stderr": CANARY}}));
        let err = start_error(&driver, &fake).await;
        assert_auth(&err, "credential_decryption_failed");
        texts.push(err.to_string());
    }
    texts.sort();
    texts.dedup();
    assert_eq!(texts.len(), 6, "{texts:?}");

    for key in [String::new(), format!("{CANARY}\nsecond line")] {
        fake.configure(json!({"helper": {"key": key}}));
        assert_auth(&start_error(&driver, &fake).await, "credential_unusable");
    }
    fake.configure(json!({"helper": {"key": CANARY.repeat(1000)}}));
    assert_auth(
        &start_error(&driver, &fake).await,
        "credential_decryption_failed",
    );
    assert!(!fake.has_app_server());
}

/// Collects everything that the process logs, at every level.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn canary_key_appears_only_in_the_reply_that_carries_it() {
    let log = Log::default();
    let writer = log.clone();
    // The test runtime has one thread, so this covers the tasks of the driver too.
    let _guard = tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
        .with_writer(move || writer.clone())
        .set_default();

    let fake = FakeInstall::new();
    fake.store_key("enc:v2:os:stored");
    fake.configure(json!({"expected_key": CANARY, "helper": {"key": CANARY, "stderr": CANARY}}));
    let driver = fake.driver();
    let mut seen = Vec::new();

    let mut spec = session_spec(fake.workspace());
    spec.role_instructions = Some("Be concise.".into());
    let mut live = Live::start(&driver, spec).await;
    seen.push(format!("{driver:?}"));
    seen.push(format!("{:?}", live.session.effective_settings()));
    seen.push(format!("{:?}", live.session.session_capabilities()));

    let request = live.run_to_request("leak_key_in_answer").await;
    seen.push(format!("{request:?}"));
    live.decide(&request, "deny_once").await;
    let events = live.until_turn_end().await;
    assert_eq!(answer_text(&events), "False <redacted>");
    seen.push(serde_json::to_string(&events).expect("events"));

    for prompt in [
        "basic_stream",
        "leak_key_everywhere",
        "foreign_key_requests",
        "unsupported_requests",
        "classified_errors",
    ] {
        let events = live.run(prompt).await;
        seen.push(format!("{events:?}"));
        seen.push(serde_json::to_string(&events).expect("events"));
    }
    let err = live
        .session
        .send_turn(turn("reject_turn"))
        .await
        .expect_err("rejected turn");
    seen.push(format!("{err} {err:?}"));
    live.session.close().await.expect("close");
    let rest = live
        .until(|event| matches!(event, NormalizedEvent::SessionClosed { .. }))
        .await;
    seen.push(format!("{rest:?}"));

    // The fake recorded argv, private files, every frame that the driver sent, and whether the
    // key was in an environment variable.
    let (carriers, others): (Vec<Value>, Vec<Value>) = fake
        .records()
        .into_iter()
        .partition(|record| !record["frame"]["result"]["requestAuth"].is_null());
    assert!(others.iter().all(|record| record["key_in_env"] != true));
    seen.extend(others.iter().map(Value::to_string));
    let log = String::from_utf8(log.0.lock().unwrap().clone()).expect("log");
    seen.push(log.clone());

    for text in &seen {
        assert!(!text.contains(CANARY), "the key leaked: {text}");
    }
    // Controls: the key was delivered, provider text was scrubbed, and the log was captured.
    assert!(!carriers.is_empty());
    assert!(carriers.iter().all(|c| c.to_string().contains(CANARY)));
    assert!(seen.iter().any(|text| text.contains("<redacted>")));
    assert!(log.contains("malformed json line"), "{log}");
    let request = &fake.records_of("helper")[0]["request"];
    assert_eq!(request["value"], "enc:v2:os:stored");
}

/// After a rotation the driver knows only the new key, and ZCode can still repeat the old one.
#[tokio::test]
async fn error_text_with_a_key_that_was_replaced_is_withheld() {
    const OLD: &str = "fake-old-key-do-not-leak";
    let fake = FakeInstall::new();
    fake.store_key(OLD);
    fake.configure(json!({"expected_key": CANARY}));
    let mut live = Live::start(&fake.driver(), session_spec(fake.workspace())).await;
    let mut seen = vec![format!("{:?}", live.run("simple_ok").await)];
    assert!(
        seen[0].contains("401 invalid api key <redacted>"),
        "{seen:?}"
    );

    // The fake still holds the old key when it refuses this turn.
    fake.store_key(CANARY);
    let err = live
        .session
        .send_turn(turn("reject_turn"))
        .await
        .expect_err("rejected turn");
    assert_eq!(err.kind(), DriverErrorKind::ProviderErrorUnknown);
    assert_eq!(err.native_code(), Some("-32603"));
    seen.push(format!("{err} {err:?}"));

    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    let events = live.run("leak_previous_key").await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            NormalizedEvent::Error { error_kind: DriverErrorKind::Quota, native_code: Some(code), .. }
                if code == "rate_limited"
        )),
        "{events:?}"
    );
    seen.push(format!("{events:?}"));
    live.close().await;

    for text in &seen {
        assert!(!text.contains(OLD) && !text.contains(CANARY), "{text}");
    }
    for text in &seen[1..] {
        assert!(text.contains("the error text is withheld"), "{text}");
    }
}

#[tokio::test]
async fn rejected_key_is_dropped_and_resolved_again_for_the_next_turn() {
    let fake = FakeInstall::new();
    fake.store_key("fake-old-key-value");
    fake.configure(json!({"expected_key": CANARY}));
    let mut live = Live::start(&fake.driver(), session_spec(fake.workspace())).await;

    let events = live.run("simple_ok").await;
    assert!(events.iter().any(|event| matches!(
        event,
        NormalizedEvent::Error { error_kind: DriverErrorKind::Auth, native_code: Some(code), .. }
            if code == "auth_failed"
    )));
    assert!(matches!(
        events.last(),
        Some(NormalizedEvent::TurnCompleted {
            status: TurnTerminalStatus::Failed,
            ..
        })
    ));

    // While the login is broken, a turn fails before ZCode sees it, and the session stays open.
    fake.write_credentials(&json!({}));
    let err = live
        .session
        .send_turn(turn("simple_ok"))
        .await
        .expect_err("no key");
    assert_auth(&err, "login_required");
    assert_eq!(fake.requests("session/send").len(), 1);

    fake.store_key(CANARY);
    let events = live.run("simple_ok").await;
    assert_eq!(answer_text(&events), "ok");
    assert!(matches!(events[0], NormalizedEvent::TurnStarted { .. }));
    live.close().await;
}
