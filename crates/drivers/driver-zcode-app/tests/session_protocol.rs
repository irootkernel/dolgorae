//! Session behavior beyond the shared suite: reverse requests, approvals, questions, resume,
//! reasoning levels, and settings that must not claim more than the driver can prove.

mod support;

use std::time::{Duration, Instant};

use dolgorae_spi::{
    AgentDriver, ApprovalPolicy, AuthMode, Constraint, DriverError, DriverErrorKind,
    InteractionKind, McpServerInjection, NormalizedEvent, SessionSpec, SettingEvidence,
    ToolActivityOutcome, ToolActivityStatus, TurnInput, TurnTerminalStatus,
};
use serde_json::{Value, json};
use support::{
    FakeInstall, Live, MODEL, answer_text, decision_for, resume_spec, session_spec, turn,
};

async fn start(fake: &FakeInstall) -> Live {
    Live::start(&fake.driver(), session_spec(fake.workspace())).await
}

fn end_status(events: &[NormalizedEvent]) -> TurnTerminalStatus {
    match events.last() {
        Some(NormalizedEvent::TurnCompleted { status, .. }) => *status,
        other => panic!("no turn end: {other:?}"),
    }
}

fn count_requests(events: &[NormalizedEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, NormalizedEvent::InteractionRequested { .. }))
        .count()
}

#[tokio::test]
async fn foreign_and_unsupported_requests_are_refused() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    for prompt in ["foreign_key_requests", "unsupported_requests"] {
        assert_eq!(answer_text(&live.run(prompt).await), "refused");
    }
    live.close().await;
}

#[tokio::test]
async fn key_is_supplied_while_a_permission_request_is_open() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let request = live.run_to_request("key_while_asking").await;
    live.until(|event| {
        matches!(event, NormalizedEvent::TextDelta { delta, .. } if delta == "subagent got its key")
    })
    .await;
    live.decide(&request, "allow_once").await;
    assert_eq!(answer_text(&live.until_turn_end().await), "[true]");
    live.close().await;
}

#[tokio::test]
async fn repeated_request_is_shown_and_answered_once() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let request = live.run_to_request("ask_repeatedly").await;
    live.decide(&request, "allow_once").await;
    let events = live.until_turn_end().await;
    assert_eq!(answer_text(&events), "true");
    assert_eq!(count_requests(&events), 0, "{events:?}");
    live.close().await;
}

#[tokio::test]
async fn subagent_request_reaches_the_user() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let request = live.run_to_request("ask_from_subagent").await;
    assert!(matches!(
        request.kind,
        InteractionKind::CommandApproval { .. }
    ));
    live.decide(&request, "allow_once").await;
    assert_eq!(answer_text(&live.until_turn_end().await), "true");
    live.close().await;
}

#[tokio::test]
async fn requests_of_other_turns_and_sessions_are_never_approved_or_shown() {
    let fake = FakeInstall::new();
    for policy in [
        ApprovalPolicy::AutoApproveScoped,
        ApprovalPolicy::Interactive,
    ] {
        let mut spec = session_spec(fake.workspace());
        spec.approval_policy = policy;
        spec.mcp_servers = vec![mcp_server("dolgorae")];
        let mut live = Live::start(&fake.driver(), spec).await;
        let events = live.run("foreign_requests").await;
        assert_eq!(
            answer_text(&events),
            "[false, false, false, false, false]",
            "{policy:?}"
        );
        assert_eq!(count_requests(&events), 0, "{policy:?}: {events:?}");
        live.close().await;
    }
}

#[tokio::test]
async fn request_is_known_for_the_whole_session() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.approval_policy = ApprovalPolicy::AutoDeny;
    let mut live = Live::start(&fake.driver(), spec).await;
    for (answer, shown) in [("deny", 1), ("no reply", 0)] {
        let events = live.run("repeat_subagent_request").await;
        assert_eq!(answer_text(&events), answer);
        assert_eq!(count_requests(&events), shown, "{events:?}");
    }
    live.close().await;
}

#[tokio::test]
async fn events_of_other_turns_do_not_reach_or_end_a_turn() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    for _ in 0..2 {
        assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    }
    let events = live.run("late_events").await;
    assert_eq!(answer_text(&events), "ok");
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, NormalizedEvent::TextDelta { .. })),
        "{events:?}"
    );
    live.close().await;
}

#[tokio::test]
async fn unrelated_events_do_not_turn_a_rejection_into_an_accepted_turn() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let err = live
        .session
        .send_turn(turn("reject_after_events"))
        .await
        .expect_err("rejected turn");
    assert_eq!(err.native_code(), Some("-32010"));
    let events = live.run("simple_ok").await;
    assert!(matches!(events[0], NormalizedEvent::TurnStarted { .. }));
    assert_eq!(events.len(), 5, "only the events of this turn: {events:?}");
    live.close().await;
}

#[tokio::test]
async fn turn_that_fails_before_zcode_starts_it_ends() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let events = live.run("fail_before_start").await;
    assert!(matches!(events[0], NormalizedEvent::TurnStarted { .. }));
    assert_eq!(end_status(&events), TurnTerminalStatus::Failed);
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    live.close().await;
}

/// Submits `text` and drops the future before ZCode answers.
async fn drop_submission(live: &Live, text: &str) {
    let submission = live.session.send_turn(turn(text));
    let dropped = tokio::time::timeout(Duration::from_millis(100), submission).await;
    assert!(dropped.is_err(), "ZCode answered too early");
    let err = live
        .session
        .send_turn(turn("simple_ok"))
        .await
        .expect_err("the slot is still taken");
    assert!(err.to_string().contains("already active"), "{err}");
}

/// Submits `text` again and again while the session is busy.
async fn send_when_free(live: &Live, text: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while let Err(err) = live.session.send_turn(turn(text)).await {
        assert!(err.to_string().contains("already active"), "{err}");
        assert!(Instant::now() < deadline, "the session stays busy");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn dropped_submission_is_stopped_before_another_turn_can_start() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.approval_policy = ApprovalPolicy::AutoApproveScoped;
    spec.role_instructions = Some("You are a reviewer.".into());
    let mut live = Live::start(&fake.driver(), spec).await;
    drop_submission(&live, "wait_for_stop").await;
    send_when_free(&live, "echo_prompt next").await;

    let events = live.until_turn_end().await;
    assert!(matches!(events[0], NormalizedEvent::TurnStarted { .. }));
    assert!(!format!("{events:?}").contains("unseen"), "{events:?}");
    // ZCode took the dropped turn, so it already has the role instructions.
    assert_eq!(answer_text(&events), "echo_prompt next");
    assert_eq!(fake.requests("session/stop").len(), 1);
    assert_eq!(fake.decisions(), ["deny"]);
    live.close().await;
}

#[tokio::test]
async fn dropped_submission_that_zcode_refuses_frees_the_session_again() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.role_instructions = Some("You are a reviewer.".into());
    let mut live = Live::start(&fake.driver(), spec).await;
    drop_submission(&live, "slow_reject_turn").await;
    send_when_free(&live, "echo_prompt next").await;
    assert_eq!(
        answer_text(&live.until_turn_end().await),
        "You are a reviewer.\n\necho_prompt next"
    );
    live.close().await;
}

#[tokio::test]
async fn session_ends_when_zcode_never_ends_a_dropped_submission() {
    let fake = FakeInstall::new();
    let driver = fake.driver().with_answer_limit(Duration::from_secs(1));
    let mut live = Live::start(&driver, session_spec(fake.workspace())).await;
    drop_submission(&live, "ignore_stop").await;
    let event = live.next().await;
    let NormalizedEvent::SessionClosed {
        reason: Some(reason),
    } = &event
    else {
        panic!("{event:?}");
    };
    assert!(reason.contains("submission was cancelled"), "{reason}");
    assert!(live.session.send_turn(turn("simple_ok")).await.is_err());
    live.close().await;

    let mut live = Live::resume(&driver, resume_spec("session-1", fake.workspace())).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    live.close().await;
}

#[tokio::test]
async fn closing_session_approves_and_shows_nothing() {
    let fake = FakeInstall::new();
    fake.configure(json!({"slow_close": true}));

    // An open request is refused, and a late answer of the user changes nothing.
    let mut live = start(&fake).await;
    let request = live.run_to_request("ask_once").await;
    let (closed, answered) = tokio::join!(live.session.close(), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let answer = decision_for(&request, "allow_once");
        live.session.answer_interaction(answer).await
    });
    closed.expect("close");
    assert!(answered.is_err(), "the answer came after the close");
    let rest = live
        .until(|event| matches!(event, NormalizedEvent::SessionClosed { .. }))
        .await;
    assert_eq!(count_requests(&rest), 0, "{rest:?}");

    // A request that the policy would approve arrives while the session closes.
    let mut spec = session_spec(fake.workspace());
    spec.approval_policy = ApprovalPolicy::AutoApproveScoped;
    let mut live = Live::start(&fake.driver(), spec).await;
    live.session
        .send_turn(turn("interrupt_me"))
        .await
        .expect("send turn");
    live.until(|event| matches!(event, NormalizedEvent::TextDelta { .. }))
        .await;
    live.close().await;

    // The open request, and one request during each close.
    assert_eq!(fake.decisions(), ["deny", "deny", "deny"]);
}

#[tokio::test]
async fn close_is_bounded_when_zcode_no_longer_reads_its_input() {
    let fake = FakeInstall::new();
    let driver = fake.driver().with_close_limit(Duration::from_millis(100));
    let mut live = Live::start(&driver, session_spec(fake.workspace())).await;
    live.run("go_deaf").await;
    let large = "x".repeat(1024 * 1024);
    let (sent, closed) = tokio::join!(live.session.send_turn(turn(&large)), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        tokio::time::timeout(Duration::from_secs(10), live.session.close()).await
    });
    closed.expect("close() did not return").expect("close");
    assert!(sent.is_err(), "the turn was never read");
}

#[tokio::test]
async fn denied_tool_is_closed_by_the_driver() {
    let fake = FakeInstall::new();
    for decision in ["deny_once", "cancel"] {
        let mut live = start(&fake).await;
        let request = live.run_to_request("ask_once").await;
        live.decide(&request, decision).await;
        let events = live.until_turn_end().await;
        let denied: Vec<_> = events
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    NormalizedEvent::ToolActivity {
                        status: ToolActivityStatus::Failed,
                        outcome: Some(ToolActivityOutcome::Denied),
                        command: Some(command),
                        denied: Some(_),
                        ..
                    } if command == "ls"
                )
            })
            .collect();
        assert_eq!(denied.len(), 1, "{events:?}");
        assert_eq!(answer_text(&events), "false");
        assert_eq!(end_status(&events), TurnTerminalStatus::Completed);
        live.close().await;
    }
}

#[tokio::test]
async fn interrupt_resolves_open_requests_and_ends_the_turn_as_interrupted() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let request = live.run_to_request("ask_once").await;
    live.session
        .interrupt_turn(&request.turn_id)
        .await
        .expect("interrupt");
    let events = live.until_turn_end().await;
    assert!(events.iter().any(|event| matches!(
        event,
        NormalizedEvent::InteractionResolved { interaction_id, decision_id: None, .. }
            if *interaction_id == request.interaction_id
    )));
    assert_eq!(end_status(&events), TurnTerminalStatus::Interrupted);
    let late = live
        .session
        .answer_interaction(decision_for(&request, "allow_once"))
        .await;
    assert!(late.is_err(), "the request is gone");

    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    live.close().await;
}

/// ZCode can end a turn that is stopped during its preparation without any event.
#[tokio::test]
async fn interrupt_before_zcode_starts_the_turn_ends_it_once() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let sent = live.session.send_turn(turn("end_without_event")).await;
    let turn_id = sent.expect("send turn").turn_id;
    live.session
        .interrupt_turn(&turn_id)
        .await
        .expect("interrupt");
    let events = live.until_turn_end().await;
    assert_eq!(end_status(&events), TurnTerminalStatus::Interrupted);
    assert_eq!(events.len(), 2, "started and completed: {events:?}");

    // The session is free again, and a late end of the stopped turn changes nothing.
    assert_eq!(answer_text(&live.run("late_events").await), "ok");
    live.close().await;
}

fn mcp_server(name: &str) -> McpServerInjection {
    McpServerInjection {
        name: name.to_owned(),
        command: "/bin/dolgorae".into(),
        args: vec!["mcp".into(), "--scoped".into()],
        env: [("DOLGORAE_ACTOR_TOKEN".to_owned(), "token".to_owned())].into(),
    }
}

#[tokio::test]
async fn attached_mcp_server_is_approved_silently_and_others_are_not() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.approval_policy = ApprovalPolicy::AutoDeny;
    spec.env
        .insert("AQUARIUM_CONTEXT".into(), "context-value".into());
    spec.mcp_servers = vec![mcp_server("dolgorae")];
    let mut live = Live::start(&fake.driver(), spec).await;
    let events = live.run("ask_mailbox").await;
    assert_eq!(answer_text(&events), "true");
    assert_eq!(count_requests(&events), 0);
    assert!(events.iter().any(|event| matches!(
        event,
        NormalizedEvent::ToolActivity { mcp_server: Some(server), tool_name, .. }
            if server == "dolgorae" && tool_name == "send_message"
    )));

    // `approval_all` also calls a tool of the server "caller" and shows its form.
    let events = live.run("approval_all").await;
    let resolved: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            NormalizedEvent::InteractionResolved { decision_id, .. } => decision_id.as_deref(),
            _ => None,
        })
        .collect();
    assert_eq!(
        resolved,
        ["deny_once"; 5]
            .into_iter()
            .chain(["cancel"])
            .collect::<Vec<_>>()
    );
    live.close().await;
    assert_eq!(
        fake.requests("session/create")[0]["mcpServers"],
        json!([{
            "name": "dolgorae",
            "command": "/bin/dolgorae",
            "args": ["mcp", "--scoped"],
            "env": [
                {"name": "DOLGORAE_ACTOR_TOKEN", "value": "token"},
                {"name": "AQUARIUM_CONTEXT", "value": "context-value"},
            ],
        }])
    );
}

#[tokio::test]
async fn allow_rule_does_not_cover_a_tool_of_a_similarly_named_server() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.approval_policy = ApprovalPolicy::AutoDeny;
    spec.mcp_servers = vec![mcp_server("dolgorae")];
    let mut live = Live::start(&fake.driver(), spec).await;
    let events = live.run("ask_ambiguous_server").await;
    assert_eq!(answer_text(&events), "false", "{events:?}");
    assert_eq!(count_requests(&events), 1);
    live.close().await;
}

#[tokio::test]
async fn mcp_server_names_that_zcode_would_change_are_refused_before_anything_starts() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    for name in ["", "my.srv", "my srv", "sérver", "a__b", "_a", "a_", "_"] {
        let mut start = session_spec(fake.workspace());
        start.mcp_servers = vec![mcp_server("valid"), mcp_server(name)];
        let mut resume = resume_spec("session-1", fake.workspace());
        resume.mcp_servers = start.mcp_servers.clone();
        for result in [
            driver.start_session(start).await,
            driver.resume_session(resume).await,
        ] {
            let err = result.err().expect(name);
            assert_eq!(err.kind(), DriverErrorKind::InvalidConfig, "{name}: {err}");
            assert!(err.to_string().contains("MCP server name"), "{err}");
        }
    }
    assert!(fake.records().is_empty());

    let mut spec = session_spec(fake.workspace());
    spec.mcp_servers = vec![mcp_server("my_srv-2")];
    Live::start(&driver, spec).await.close().await;
}

#[tokio::test]
async fn questions_are_answered_by_text_and_value() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let request = live.run_to_request("ask_question").await;
    let InteractionKind::UserQuestion { questions } = &request.kind else {
        panic!("{:?}", request.kind);
    };
    assert_eq!(questions[0].options[0].label, "Postgres");
    let mut answer = decision_for(&request, "submit");
    answer.answers = [
        (questions[0].id.clone(), vec!["Postgres".to_owned()]),
        (
            questions[1].id.clone(),
            vec!["Unit".to_owned(), "E2E".to_owned()],
        ),
    ]
    .into();
    live.session
        .answer_interaction(answer)
        .await
        .expect("answer");
    let received: Value = serde_json::from_str(&answer_text(&live.until_turn_end().await)).unwrap();
    assert_eq!(
        received,
        json!({"Which database?": "pg", "Which checks?": "unit, e2e"})
    );

    let request = live.run_to_request("ask_question").await;
    live.decide(&request, "cancel").await;
    assert_eq!(answer_text(&live.until_turn_end().await), "\"cancel\"");
    live.close().await;
}

#[tokio::test]
async fn form_answer_that_does_not_fit_can_be_corrected() {
    let fake = FakeInstall::new();
    let mut live = start(&fake).await;
    let request = live.run_to_request("ask_form").await;
    let InteractionKind::McpElicitation {
        server_name,
        message,
        ..
    } = &request.kind
    else {
        panic!("{:?}", request.kind);
    };
    assert_eq!(
        (server_name.as_str(), message.as_str()),
        ("caller", "Deploy?")
    );

    let mut answer = decision_for(&request, "allow_once");
    answer.payload = Some(json!({"unknown": "x"}));
    let err = live
        .session
        .answer_interaction(answer.clone())
        .await
        .expect_err("unknown field");
    assert_eq!(err.kind(), DriverErrorKind::InvalidConfig);

    answer.payload = Some(json!({"confirmed": true, "target": "prod"}));
    live.session
        .answer_interaction(answer)
        .await
        .expect("answer");
    let received: Value = serde_json::from_str(&answer_text(&live.until_turn_end().await)).unwrap();
    assert_eq!(
        received,
        json!({"Deploy?\n\nconfirmed": "true", "Deploy?\n\ntarget": "prod"})
    );
    live.close().await;
}

#[tokio::test]
async fn role_instructions_are_sent_once_and_survive_a_rejected_turn() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.role_instructions = Some("You are a reviewer.".into());
    let mut live = Live::start(&fake.driver(), spec).await;
    live.session
        .send_turn(turn("reject_turn"))
        .await
        .expect_err("rejected");
    assert_eq!(
        answer_text(&live.run("echo_prompt first").await),
        "You are a reviewer.\n\necho_prompt first"
    );
    assert_eq!(
        answer_text(&live.run("echo_prompt second").await),
        "echo_prompt second"
    );
    live.close().await;
}

#[tokio::test]
async fn each_turn_names_only_the_schema_that_its_answer_must_match() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.role_instructions = Some("You are a reviewer.".into());
    spec.output_schema = Some(json!({"title": "session schema"}));
    let mut live = Live::start(&fake.driver(), spec).await;
    for (own, used, unused) in [
        (Some("turn schema"), "turn schema", "session schema"),
        (None, "session schema", "turn schema"),
    ] {
        let input = TurnInput {
            output_schema_override: own.map(|title| json!({"title": title})),
            ..turn("echo_prompt now")
        };
        live.session.send_turn(input).await.expect("send turn");
        let sent = answer_text(&live.until_turn_end().await);
        assert_eq!(sent.matches("JSON Schema").count(), 1, "{sent}");
        assert!(sent.contains(used) && !sent.contains(unused), "{sent}");
        // Only the first turn carries the role.
        assert_eq!(sent.contains("You are a reviewer."), own.is_some());
    }
    live.run("/compact").await;
    let compact = fake.requests("session/send").pop().expect("sent");
    assert_eq!(compact["content"], "/compact");
    live.close().await;
}

#[tokio::test]
async fn resume_returns_to_a_coding_plan_model() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let usage_billed = json!({"providerId": "zai-api", "modelId": MODEL});
    fake.configure(json!({"resume_model": usage_billed}));
    let live = Live::resume(&driver, resume_spec("session-1", fake.workspace())).await;
    assert_eq!(live.session.provider_session_id(), "session-1");
    let model = live.session.effective_settings().model;
    assert_eq!(model.value.as_deref(), Some(MODEL));
    assert_eq!(model.evidence, SettingEvidence::ProviderReported);
    live.close().await;

    fake.configure(json!({}));
    let mut spec = resume_spec("session-1", fake.workspace());
    spec.model = Some("GLM-5.3".into());
    spec.effort = Some("max".into());
    let live = Live::resume(&driver, spec).await;
    let settings = live.session.effective_settings();
    assert_eq!(settings.model.value.as_deref(), Some("GLM-5.3"));
    assert_eq!(settings.effort.value.as_deref(), Some("max"));
    live.close().await;

    // The stored model already fits, so nothing is changed.
    Live::resume(&driver, resume_spec("session-1", fake.workspace()))
        .await
        .close()
        .await;
    assert_eq!(fake.requests("session/setModel").len(), 2);

    let err = driver
        .resume_session(resume_spec("missing", fake.workspace()))
        .await
        .err()
        .expect("unknown session");
    assert_eq!(err.kind(), DriverErrorKind::InvalidConfig);
    assert_eq!(err.native_code(), Some("-32004"));
}

#[tokio::test]
async fn resume_takes_the_reasoning_level_from_the_target_model() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let usage_billed = json!({"providerId": "zai-api", "modelId": MODEL});
    for (stored, sent) in [
        (json!(null), "max"),
        (json!("only-in-desktop"), "max"),
        (json!("low"), "low"),
    ] {
        fake.configure(json!({"resume_model": usage_billed, "resume_level": stored}));
        let live = Live::resume(&driver, resume_spec("session-1", fake.workspace())).await;
        let effort = live.session.effective_settings().effort;
        assert_eq!(effort.value.as_deref(), Some(sent), "{stored}");
        live.close().await;
        let request = fake.requests("session/setModel").pop().expect("setModel");
        assert_eq!(request["model"]["options"]["reasoningLevel"], sent);
    }

    let calls = fake.requests("session/setModel").len();
    fake.configure(json!({
        "resume_model": usage_billed, "resume_level": null, "default_level": null,
    }));
    let err = driver
        .resume_session(resume_spec("session-1", fake.workspace()))
        .await
        .err()
        .expect("no usable level");
    assert_eq!(err.kind(), DriverErrorKind::InvalidConfig);
    assert!(err.to_string().contains("reasoning level"), "{err}");
    assert_eq!(fake.requests("session/setModel").len(), calls);
}

#[tokio::test]
async fn resume_applies_a_requested_reasoning_level_to_the_stored_model() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    fake.configure(json!({"resume_level": "high"}));
    let spec = |effort: Option<&str>| {
        let mut spec = resume_spec("session-1", fake.workspace());
        spec.effort = effort.map(str::to_owned);
        spec
    };
    for (requested, effective, calls) in [
        (None, "high", 0),
        (Some("high"), "high", 0),
        (Some("low"), "low", 1),
    ] {
        let live = Live::resume(&driver, spec(requested)).await;
        let effort = live.session.effective_settings().effort;
        assert_eq!(effort.value.as_deref(), Some(effective), "{requested:?}");
        live.close().await;
        assert_eq!(fake.requests("session/setThoughtLevel").len(), calls);
    }

    let err = driver.resume_session(spec(Some("ultra"))).await.err();
    let err = err.expect("the model does not offer this level");
    assert!(matches!(err, DriverError::InvalidConfig(_)), "{err:?}");
    assert!(err.to_string().contains("'ultra'"), "{err}");
    assert_eq!(fake.requests("session/setThoughtLevel").len(), 1);
    assert!(fake.requests("session/setModel").is_empty());
}

#[tokio::test]
async fn prompts_that_zcode_runs_as_file_commands_are_scoped_to_constrained_sessions() {
    use dolgorae_spi::{AccessMode, WriteScope};

    let fake = FakeInstall::new();
    // Unconstrained workspace_write allows /rewind and /fork (in roles and turns) without
    // prepending output_schema ahead of slash commands.
    let mut unconstrained = session_spec(fake.workspace());
    unconstrained.role_instructions = Some("/rewind role".into());
    unconstrained.output_schema = Some(json!({"title": "session schema"}));
    let mut live = Live::start(&fake.driver(), unconstrained).await;
    for text in ["/compact", "/rewind latest", "/fork"] {
        let events = live.run(text).await;
        assert_eq!(end_status(&events), TurnTerminalStatus::Completed, "{text}");
        let sent = fake.requests("session/send").pop().expect("sent");
        let content = sent["content"].as_str().expect("content");
        assert!(!content.contains("JSON Schema"), "{text}: {content}");
    }
    // Explicit output_schema_override is also cleared ahead of allowed /rewind and /fork.
    for (text, prefix) in [("/rewind latest", "/rewind"), ("/fork", "/fork")] {
        let input = TurnInput {
            output_schema_override: Some(json!({"title": "explicit schema"})),
            ..turn(text)
        };
        live.session.send_turn(input).await.expect("send turn");
        assert_eq!(
            end_status(&live.until_turn_end().await),
            TurnTerminalStatus::Completed
        );
        let sent = fake.requests("session/send").pop().expect("sent");
        let content = sent["content"].as_str().expect("content");
        assert!(content.starts_with(prefix), "{text}: {content}");
        assert!(!content.contains("JSON Schema"), "{text}: {content}");
    }
    live.close().await;

    // Constrained sessions refuse /rewind and /fork in both role instructions and turns:
    // read_only, write_scope (WorkspaceOnly / None), and standalone workspace-overlapping read_roots.
    type SpecCase = (&'static str, fn(&mut SessionSpec));
    let cases: [SpecCase; 4] = [
        ("read_only", |s| s.access = AccessMode::ReadOnly),
        ("write_scope_workspace_only", |s| {
            s.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
        }),
        ("write_scope_none", |s| {
            s.constraints.write_scope = Some(Constraint::optional(WriteScope::None));
        }),
        ("read_roots_overlapping_workspace", |s| {
            s.access = AccessMode::WorkspaceWrite;
            s.constraints.write_scope = None;
            let root = s.workspace.to_str().unwrap().to_owned();
            s.constraints.read_roots = Some(Constraint::optional(vec![root]));
        }),
    ];
    for (label, apply) in cases {
        let fake = FakeInstall::new();
        let mut spec = session_spec(fake.workspace());
        apply(&mut spec);
        let live = Live::start(&fake.driver(), spec.clone()).await;
        for (text, command) in [
            ("/rewind latest", "/rewind"),
            (" \n\u{feff}/rewind\u{feff}", "/rewind"),
            ("/fork", "/fork"),
            ("/fork\tsimple_ok", "/fork"),
        ] {
            let input = TurnInput {
                effort: Some("low".into()),
                ..turn(text)
            };
            let err = live.session.send_turn(input).await.expect_err(label);
            assert!(
                matches!(err, DriverError::Unsupported(_)),
                "{label}: {err:?}"
            );
            assert!(err.to_string().contains(command), "{label}: {err}");
        }
        assert!(
            fake.requests("session/setThoughtLevel").is_empty(),
            "{label}"
        );
        assert!(fake.requests("session/send").is_empty(), "{label}");
        live.close().await;

        let starts = fake.records().len();
        spec.role_instructions = Some("/rewind code".into());
        let err = fake.driver().start_session(spec).await.err();
        assert!(
            matches!(err, Some(DriverError::Unsupported(_))),
            "{label}: {err:?}"
        );
        assert_eq!(fake.records().len(), starts, "{label}: nothing may start");
    }
}

#[tokio::test]
async fn resume_resets_a_mode_that_skips_approvals() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    fake.configure(json!({"resume_mode": "yolo"}));
    let mut spec = resume_spec("session-1", fake.workspace());
    spec.approval_policy = ApprovalPolicy::AutoDeny;
    let mut live = Live::resume(&driver, spec).await;
    let approval = live.session.effective_settings().approval_behavior;
    let mode = approval.value.and_then(|value| value.provider_policy);
    assert_eq!(mode.as_deref(), Some("build"));
    let events = live.run("ask_once").await;
    assert_eq!(count_requests(&events), 1, "{events:?}");
    assert_eq!(answer_text(&events), "false");
    live.close().await;
    let reset = json!({"sessionId": "session-1", "mode": "build"});
    assert_eq!(fake.requests("session/setMode"), [reset]);

    // A session that is already in `build` is left alone.
    fake.configure(json!({}));
    Live::resume(&driver, resume_spec("session-1", fake.workspace()))
        .await
        .close()
        .await;
    assert_eq!(fake.requests("session/setMode").len(), 1);
}

#[tokio::test]
async fn a_session_whose_build_mode_is_not_confirmed_does_not_open() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    for resume in [
        json!({"resume_mode": "yolo", "set_mode": "yolo"}),
        json!({"resume_mode": "guarded", "set_mode": null}),
        json!({"resume_mode": null, "set_mode": null}),
    ] {
        fake.configure(resume.clone());
        let result = driver
            .resume_session(resume_spec("session-1", fake.workspace()))
            .await;
        assert_mode_error(result.err(), &resume);
    }
    assert_eq!(fake.requests("session/setMode").len(), 3);

    for create in [json!({"create_mode": "edit"}), json!({"create_mode": null})] {
        fake.configure(create.clone());
        let result = driver.start_session(session_spec(fake.workspace())).await;
        assert_mode_error(result.err(), &create);
    }
    assert_eq!(fake.requests("session/setMode").len(), 3);
    assert!(fake.requests("session/subscribe").is_empty());
}

fn assert_mode_error(err: Option<DriverError>, case: &Value) {
    let err = err.unwrap_or_else(|| panic!("the session opened: {case}"));
    assert_eq!(err.kind(), DriverErrorKind::Protocol, "{case}: {err}");
    assert!(err.to_string().contains("permission mode"), "{case}: {err}");
}

#[tokio::test]
async fn unsupported_reasoning_level_returns_to_the_level_of_the_session() {
    let fake = FakeInstall::new();
    // ZCode offers `max` but does not accept it.
    fake.configure(json!({"refuse_level": "max"}));
    let mut spec = session_spec(fake.workspace());
    spec.effort = Some("high".into());
    let mut live = Live::start(&fake.driver(), spec).await;
    for (level, applied, calls) in [
        (Some("ultra"), Some(false), 0),
        (Some("high"), Some(true), 0),
        (Some("low"), Some(true), 1),
        (None, None, 2),
        (None, None, 2),
        (Some("low"), Some(true), 3),
        (Some("ultra"), Some(false), 4),
        (Some("max"), Some(false), 6),
    ] {
        let ack = live
            .session
            .send_turn(TurnInput {
                effort: level.map(str::to_owned),
                ..turn("simple_ok")
            })
            .await
            .expect("send turn");
        live.until_turn_end().await;
        assert_eq!(ack.effort_applied, applied, "{level:?}");
        assert_eq!(fake.requests("session/setThoughtLevel").len(), calls);
    }
    let levels: Vec<Value> = fake
        .requests("session/setThoughtLevel")
        .iter()
        .map(|params| params["thoughtLevel"].clone())
        .collect();
    assert_eq!(levels, ["low", "high", "low", "high", "max", "high"]);
    live.close().await;
}

#[tokio::test]
async fn unmet_requests_fail_before_the_key_is_read_and_the_app_server_starts() {
    let fake = FakeInstall::new();
    fake.store_key("enc:v2:os:stored");
    let driver = fake.driver();
    let with = |change: fn(&mut SessionSpec)| {
        let mut spec = session_spec(fake.workspace());
        change(&mut spec);
        spec
    };
    let usage_billed = with(|spec| spec.model = Some("zai-api/GLM-5.4".into()));
    let unsupported = [
        with(|spec| {
            spec.constraints.network_access = Some(Constraint::required(false));
            spec.mcp_servers = vec![mcp_server("dolgorae")];
        }),
        with(|spec| spec.constraints.non_persistent_history = Some(Constraint::required(true))),
        with(|spec| spec.constraints.read_roots = Some(Constraint::required(vec!["/usr".into()]))),
    ];
    let kind = driver
        .start_session(usage_billed)
        .await
        .err()
        .unwrap()
        .kind();
    assert_eq!(kind, DriverErrorKind::InvalidConfig);
    assert!(fake.records().is_empty());
    for spec in unsupported {
        let constraints = format!("{:?}", spec.constraints);
        let err = driver.start_session(spec).await.err().expect(&constraints);
        assert!(
            matches!(err, DriverError::Unsupported(_)),
            "{constraints}: {err:?}"
        );
    }
    let records = fake.records();
    assert_eq!(records.len(), 1, "only the version probe runs: {records:?}");
    assert_eq!(records[0]["argv"][1], "--version");
}

#[tokio::test]
async fn settings_claim_only_what_is_known() {
    let fake = FakeInstall::new();
    let mut spec = session_spec(fake.workspace());
    spec.constraints.network_access = Some(Constraint::optional(false));
    spec.constraints.read_roots = Some(Constraint::optional(vec!["/usr".into()]));
    spec.mcp_servers = vec![mcp_server("caller")];
    let live = Live::start(&fake.driver(), spec).await;
    let settings = live.session.effective_settings();
    live.close().await;

    let value = serde_json::to_value(&settings).expect("settings");
    for name in [
        "write_scope",
        "read_scope",
        "read_roots",
        "network_access",
        "tool_surface",
        "web_search",
        "non_persistent_history",
        "mcp_servers",
    ] {
        assert_eq!(value[name]["evidence"], "unverified", "{name}: {value}");
    }
    assert!(
        !value["config_isolation"].to_string().contains("enforced"),
        "{value}"
    );
    assert_eq!(settings.auth_mode.value, AuthMode::Subscription);
    assert_eq!(
        settings.auth_mode.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(settings.model.value.as_deref(), Some(MODEL));
    assert_eq!(
        settings.working_directory.value.as_deref(),
        fake.workspace().to_str()
    );
}
