//! Fixtures shared by the integration tests: a fake ZCode installation and event helpers.
#![allow(dead_code)] // each test binary uses a part of this module

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, DriverSession, EventReceiver, InteractionAnswer,
    InteractionRequest, NormalizedEvent, ResumeSpec, SessionSpec, TurnInput,
};
use driver_zcode_app::{ZcodeAppDriver, ZcodeInstall};
use serde_json::{Value, json};

/// An obviously fake key. No test may find it anywhere except in the reply that carries it.
pub const CANARY: &str = "fake-zcode-canary-key-do-not-leak";
pub const MODEL: &str = "GLM-5.4";
const EVENT_TIMEOUT: Duration = Duration::from_secs(15);

struct FakeZcodeTemplate {
    files: Vec<(PathBuf, Vec<u8>, u32)>,
}

impl FakeZcodeTemplate {
    fn get() -> &'static Self {
        static FAKE_ZCODE_TEMPLATE: OnceLock<FakeZcodeTemplate> = OnceLock::new();
        FAKE_ZCODE_TEMPLATE.get_or_init(|| {
            let staging = TestTempDir::new("zc-tpl");
            let made = Command::new("python3")
                .arg(test_file("make_fake_install.py"))
                .arg(staging.path())
                .arg(CANARY)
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

    fn materialize_into(&self, root: &Path) {
        for (rel, bytes, mode) in &self.files {
            let dst = root.join(rel);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent).expect("create template parent dir");
            }
            fs::write(&dst, bytes).expect("write materialized template file");
            fs::set_permissions(&dst, fs::Permissions::from_mode(*mode))
                .expect("set materialized template file mode");
        }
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

/// Temporary directory with a fake `ZCode.app`, a `HOME` that holds a fake login, and a workspace.
pub struct FakeInstall {
    _dir: TestTempDir,
    root: PathBuf,
}

impl FakeInstall {
    pub fn new() -> Self {
        let dir = TestTempDir::new("zcode");
        fs::create_dir(dir.path().join("workspace")).expect("create workspace");
        let root = fs::canonicalize(dir.path()).expect("canonical fixture directory");
        FakeZcodeTemplate::get().materialize_into(&root);
        let install = Self { _dir: dir, root };
        install.configure(json!({}));
        install
    }

    /// Sets the options of the fake; `record` is always on.
    pub fn configure(&self, mut options: Value) {
        options["record"] = json!(self.root.join("record.jsonl"));
        fs::write(self.config_path(), options.to_string()).expect("write fake.json");
    }

    pub fn config_path(&self) -> PathBuf {
        self.bundle().join("Contents/Resources/fake.json")
    }

    pub fn bundle(&self) -> PathBuf {
        self.root.join("ZCode.app")
    }

    pub fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    pub fn workspace(&self) -> PathBuf {
        self.root.join("workspace")
    }

    pub fn install(&self) -> ZcodeInstall {
        ZcodeInstall {
            bin: None,
            app_bundle: Some(self.bundle()),
            home: Some(self.home()),
        }
    }

    /// Driver that accepts the unsigned fake bundle.
    pub fn driver(&self) -> ZcodeAppDriver {
        ZcodeAppDriver::with_install(self.install()).accept_unsigned_bundle()
    }

    pub fn write_settings(&self, settings: &Value) {
        self.write_state("setting.json", settings);
    }

    pub fn write_credentials(&self, credentials: &Value) {
        self.write_state("credentials.json", credentials);
    }

    /// Stores `value` as the only Coding Plan key.
    pub fn store_key(&self, value: &str) {
        self.write_credentials(&json!({PLAN_ENTRY: value}));
    }

    fn write_state(&self, name: &str, value: &Value) {
        fs::write(self.home().join(".zcode/v2").join(name), value.to_string())
            .expect("write login file");
    }

    /// Everything the fake recorded, in order.
    pub fn records(&self) -> Vec<Value> {
        fs::read_to_string(self.root.join("record.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).expect("record line"))
            .collect()
    }

    /// Whether an app-server was started. The version probe also runs before a failed start.
    pub fn has_app_server(&self) -> bool {
        let starts = self.records_of("start");
        starts
            .iter()
            .any(|start| start["argv"].to_string().contains("app-server"))
    }

    pub fn records_of(&self, kind: &str) -> Vec<Value> {
        let mut records = self.records();
        records.retain(|record| record["kind"] == kind);
        records
    }

    /// Parameters of every request that the driver sent for `method`.
    pub fn requests(&self, method: &str) -> Vec<Value> {
        self.records_of("in")
            .into_iter()
            .filter(|record| record["frame"]["method"] == method)
            .map(|mut record| record["frame"]["params"].take())
            .collect()
    }

    /// Every decision that the driver sent as the answer to a permission request.
    pub fn decisions(&self) -> Vec<String> {
        self.records_of("in")
            .iter()
            .filter_map(|record| record["frame"]["result"]["decision"].as_str())
            .map(str::to_owned)
            .collect()
    }
}

pub const PLAN_ENTRY: &str = "account-provider:coding-plan:account:zai-individual-coding-plan:account:me%40example.com:api-key";

pub fn test_file(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join(name)
}

pub fn session_spec(workspace: PathBuf) -> SessionSpec {
    SessionSpec {
        workspace,
        role_instructions: None,
        model: None,
        effort: None,
        access: AccessMode::WorkspaceWrite,
        approval_policy: ApprovalPolicy::Interactive,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: Default::default(),
    }
}

pub fn resume_spec(session_id: &str, workspace: PathBuf) -> ResumeSpec {
    let spec = session_spec(workspace);
    ResumeSpec {
        provider_session_id: session_id.to_owned(),
        workspace: spec.workspace,
        role_instructions: None,
        model: None,
        effort: None,
        access: spec.access,
        approval_policy: spec.approval_policy,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: Default::default(),
    }
}

pub fn turn(text: &str) -> TurnInput {
    TurnInput {
        text: text.to_owned(),
        effort: None,
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

/// A running session together with its event stream.
pub struct Live {
    pub session: Box<dyn DriverSession>,
    pub events: EventReceiver,
    /// The longest pause between two events.
    pub timeout: Duration,
}

impl Live {
    pub async fn start(driver: &ZcodeAppDriver, spec: SessionSpec) -> Self {
        Self::of(driver.start_session(spec).await.expect("start session"))
    }

    pub async fn resume(driver: &ZcodeAppDriver, spec: ResumeSpec) -> Self {
        Self::of(driver.resume_session(spec).await.expect("resume session"))
    }

    fn of(mut session: Box<dyn DriverSession>) -> Self {
        let events = session.take_events().expect("event stream");
        Self {
            session,
            events,
            timeout: EVENT_TIMEOUT,
        }
    }

    pub async fn next(&mut self) -> NormalizedEvent {
        tokio::time::timeout(self.timeout, self.events.recv())
            .await
            .expect("timed out waiting for an event")
            .expect("event stream ended")
    }

    /// Collects events up to and including the first one that `last` matches.
    pub async fn until(&mut self, last: impl Fn(&NormalizedEvent) -> bool) -> Vec<NormalizedEvent> {
        let mut events = Vec::new();
        loop {
            events.push(self.next().await);
            if last(&events[events.len() - 1]) {
                return events;
            }
        }
    }

    pub async fn until_turn_end(&mut self) -> Vec<NormalizedEvent> {
        self.until(|e| matches!(e, NormalizedEvent::TurnCompleted { .. }))
            .await
    }

    /// Runs one turn that needs no user decision.
    pub async fn run(&mut self, text: &str) -> Vec<NormalizedEvent> {
        self.session.send_turn(turn(text)).await.expect("send turn");
        self.until_turn_end().await
    }

    /// Runs a turn up to its first interaction and returns that interaction.
    pub async fn run_to_request(&mut self, text: &str) -> InteractionRequest {
        self.session.send_turn(turn(text)).await.expect("send turn");
        let events = self
            .until(|e| matches!(e, NormalizedEvent::InteractionRequested { .. }))
            .await;
        match events.into_iter().next_back() {
            Some(NormalizedEvent::InteractionRequested { request }) => request,
            other => panic!("no interaction: {other:?}"),
        }
    }

    pub async fn decide(&self, request: &InteractionRequest, decision: &str) {
        self.session
            .answer_interaction(decision_for(request, decision))
            .await
            .expect("answer");
    }

    pub async fn close(self) {
        self.session.close().await.expect("close");
    }
}

pub fn decision_for(request: &InteractionRequest, decision: &str) -> InteractionAnswer {
    InteractionAnswer {
        interaction_id: request.interaction_id.clone(),
        decision_id: decision.to_owned(),
        answers: BTreeMap::new(),
        payload: None,
    }
}

/// The final answer of a turn.
pub fn answer_text(events: &[NormalizedEvent]) -> String {
    events
        .iter()
        .find_map(|event| match event {
            NormalizedEvent::AssistantMessage { text, .. } => Some(text.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no answer in {events:?}"))
}
