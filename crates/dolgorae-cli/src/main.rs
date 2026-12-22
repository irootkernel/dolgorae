//! Dolgorae v2 CLI and sole composition root wiring drivers into core/API/MCP.

mod commands;

use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use commands::CliEnv;
use dolgorae_api::UdsClient;
use dolgorae_core::{AccessMode, ApprovalPolicy, MailboxMessageKind, MailboxToolProfile, WaitMode};
use dolgorae_mcp::McpMailboxProfile;
use dolgorae_spi::AgentDriver;
use driver_agy_acp::AgyAcpDriver;
use driver_claude_wire::ClaudeWireDriver;
use driver_codex_app::CodexAppDriver;
use driver_grok_acp::GrokAcpDriver;
use driver_zcode_app::ZcodeAppDriver;

const CLI_VERSION: &str = concat!("v", env!("CARGO_PKG_VERSION"));

#[derive(Debug, Parser)]
#[command(
    name = "dolgorae",
    version = CLI_VERSION,
    about = "Dolgorae v2 multi-provider actor control layer"
)]
struct Cli {
    /// Explicit Dolgorae home directory (defaults to DOLGORAE_HOME or ~/.dolgorae).
    #[arg(long, global = true)]
    home: Option<PathBuf>,

    /// Explicit Unix domain socket path (defaults to DOLGORAE_SOCKET or <home>/run/dolgorae.sock).
    #[arg(long, global = true)]
    socket: Option<PathBuf>,

    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliAccessMode {
    ReadOnly,
    WorkspaceWrite,
}

impl From<CliAccessMode> for AccessMode {
    fn from(v: CliAccessMode) -> Self {
        match v {
            CliAccessMode::ReadOnly => Self::ReadOnly,
            CliAccessMode::WorkspaceWrite => Self::WorkspaceWrite,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliApprovalPolicy {
    Interactive,
    AutoDeny,
    AutoApproveScoped,
}

impl From<CliApprovalPolicy> for ApprovalPolicy {
    fn from(v: CliApprovalPolicy) -> Self {
        match v {
            CliApprovalPolicy::Interactive => Self::Interactive,
            CliApprovalPolicy::AutoDeny => Self::AutoDeny,
            CliApprovalPolicy::AutoApproveScoped => Self::AutoApproveScoped,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliWaitMode {
    Any,
    All,
}

impl From<CliWaitMode> for WaitMode {
    fn from(v: CliWaitMode) -> Self {
        match v {
            CliWaitMode::Any => Self::Any,
            CliWaitMode::All => Self::All,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliMailboxProfile {
    #[value(name = "full")]
    Full,
    #[value(name = "self-only", alias = "self_only")]
    SelfOnly,
}

impl From<CliMailboxProfile> for McpMailboxProfile {
    fn from(v: CliMailboxProfile) -> Self {
        match v {
            CliMailboxProfile::Full => Self::Full,
            CliMailboxProfile::SelfOnly => Self::SelfOnly,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliMailboxTools {
    #[value(name = "none")]
    None,
    #[value(name = "self_only", alias = "self-only")]
    SelfOnly,
    #[value(name = "full")]
    Full,
}

impl From<CliMailboxTools> for MailboxToolProfile {
    fn from(v: CliMailboxTools) -> Self {
        match v {
            CliMailboxTools::None => Self::None,
            CliMailboxTools::SelfOnly => Self::SelfOnly,
            CliMailboxTools::Full => Self::Full,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliMailboxKind {
    Message,
    Note,
    Instruction,
    Result,
    Alert,
}

impl From<CliMailboxKind> for MailboxMessageKind {
    fn from(v: CliMailboxKind) -> Self {
        match v {
            CliMailboxKind::Message => Self::Message,
            CliMailboxKind::Note => Self::Note,
            CliMailboxKind::Instruction => Self::Instruction,
            CliMailboxKind::Result => Self::Result,
            CliMailboxKind::Alert => Self::Alert,
        }
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Print Dolgorae version information.
    Version,
    /// Start the local UDS HTTP/1.1 JSON+SSE daemon.
    Serve,
    /// Run the stdio MCP server (External Host Mode or --scoped Actor Mode).
    Mcp {
        /// Run in Scoped Actor Mode using DOLGORAE_ACTOR_TOKEN.
        #[arg(long)]
        scoped: bool,
        /// Mailbox tool exposure profile in --scoped Actor Mode (full or self-only).
        #[arg(long = "mailbox-profile", value_enum, default_value = "full")]
        mailbox_profile: CliMailboxProfile,
    },
    /// Probe registered runtime drivers (alias for `driver list`).
    Drivers,
    /// Inspect runtime drivers.
    Driver {
        #[command(subcommand)]
        action: DriverCmd,
    },
    /// Inspect resolved Role / Persona definitions.
    Role {
        #[command(subcommand)]
        action: RoleCmd,
    },
    /// Operate unified sessions and delegated actors.
    Session {
        #[command(subcommand)]
        action: SessionCmd,
    },
    /// Manage optional workspace single-writer leases.
    Workspace {
        #[command(subcommand)]
        action: WorkspaceCmd,
    },
    /// Read immutable content-addressed artifacts.
    Artifact {
        #[command(subcommand)]
        action: ArtifactCmd,
    },
}

#[derive(Debug, Subcommand)]
enum DriverCmd {
    List,
    Doctor,
}

#[derive(Debug, Subcommand)]
enum RoleCmd {
    List {
        #[arg(long)]
        workspace: Option<PathBuf>,
    },
    Show {
        name: String,
        #[arg(long)]
        workspace: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
enum SessionCmd {
    Start {
        #[arg(long)]
        workspace: PathBuf,
        #[arg(long)]
        driver: Option<String>,
        #[arg(long)]
        role: Option<String>,
        #[arg(long = "instructions-name")]
        instructions_name: Option<String>,
        #[arg(long = "instructions-text")]
        instructions_text: Option<String>,
        #[arg(long)]
        parent: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        effort: Option<String>,
        #[arg(long, value_enum)]
        access: Option<CliAccessMode>,
        #[arg(long, value_enum)]
        approval_policy: Option<CliApprovalPolicy>,
        #[arg(long)]
        output_schema: Option<String>,
        #[arg(long)]
        allow_delegation: bool,
        #[arg(long = "mailbox-tools", value_enum)]
        mailbox_tools: Option<CliMailboxTools>,
        #[arg(long)]
        max_delegation_depth: Option<u8>,
        #[arg(long)]
        allow_actor_collaboration: Option<bool>,
        #[arg(long = "context-ref")]
        context_refs: Vec<String>,
    },
    List {
        #[arg(long)]
        parent: Option<String>,
        #[arg(long)]
        root: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        workspace: Option<String>,
        #[arg(long = "context-ref")]
        context_ref: Option<String>,
    },
    Get {
        session_id: String,
    },
    /// Show the provider-neutral activity status of a session.
    Activity {
        session_id: String,
    },
    Resume {
        session_id: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        effort: Option<String>,
        #[arg(long, value_enum)]
        access: Option<CliAccessMode>,
        #[arg(long, value_enum)]
        approval_policy: Option<CliApprovalPolicy>,
    },
    Close {
        session_id: String,
    },
    Purge {
        session_id: String,
    },
    Wait {
        #[arg(required = true)]
        session_ids: Vec<String>,
        #[arg(long, value_enum, default_value = "all")]
        mode: CliWaitMode,
        #[arg(long, default_value_t = 30_000)]
        timeout_ms: u64,
        #[arg(long)]
        waiter: Option<String>,
    },
    Turn {
        session_id: String,
        text: String,
        #[arg(long)]
        effort: Option<String>,
        #[arg(long)]
        output_schema: Option<String>,
    },
    Turns {
        session_id: String,
    },
    TurnGet {
        session_id: String,
        turn_id: String,
    },
    TurnResult {
        session_id: String,
        turn_id: String,
    },
    Interrupt {
        session_id: String,
        turn_id: String,
    },
    Timeline {
        session_id: String,
        #[arg(long)]
        page_token: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    Events {
        session_id: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long)]
        max_events: Option<usize>,
    },
    Interactions {
        session_id: String,
        #[arg(long)]
        all: bool,
    },
    Answer {
        session_id: String,
        interaction_id: String,
        #[arg(long)]
        turn_id: String,
        #[arg(long)]
        session_generation: u64,
        #[arg(long)]
        expected_interaction_revision: u64,
        #[arg(long)]
        expected_session_revision: Option<u64>,
        #[arg(long)]
        decision_id: String,
        #[arg(long)]
        payload: Option<String>,
    },
    MailboxSend {
        session_id: String,
        body: String,
        #[arg(long, value_enum, default_value = "message")]
        kind: CliMailboxKind,
        #[arg(long)]
        subject: Option<String>,
        #[arg(long)]
        from: Option<String>,
    },
    MailboxRead {
        session_id: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
}

#[derive(Debug, Subcommand)]
enum WorkspaceCmd {
    Lease {
        #[arg(long)]
        workspace: PathBuf,
        #[arg(long)]
        session_id: String,
    },
    Transfer {
        #[arg(long)]
        workspace: PathBuf,
        #[arg(long)]
        from: String,
        #[arg(long)]
        to: String,
    },
    Release {
        #[arg(long)]
        workspace: PathBuf,
        #[arg(long)]
        session_id: String,
    },
}

#[derive(Debug, Subcommand)]
enum ArtifactCmd {
    Read {
        artifact_id: String,
        #[arg(long, default_value_t = 0)]
        offset: u64,
        #[arg(long, default_value_t = 262_144)]
        max_bytes: usize,
    },
}

fn registered_drivers() -> Vec<Arc<dyn AgentDriver>> {
    vec![
        Arc::new(CodexAppDriver::new()),
        Arc::new(ClaudeWireDriver::new()),
        Arc::new(AgyAcpDriver::new()),
        Arc::new(GrokAcpDriver::new()),
        Arc::new(ZcodeAppDriver::new()),
    ]
}

fn init_stderr_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .try_init();
}

/// Controls how `clap` formats and prints help, version, and parse errors.
///
/// `Native` delegates directly to `clap::Error::print()`, preserving per-stream TTY
/// detection alongside `NO_COLOR`, `CLICOLOR_FORCE`, `CLICOLOR`, and `TERM`.
pub(crate) enum ClapErrorOutput {
    Native,
    #[cfg(test)]
    Plain,
    #[cfg(test)]
    Ansi,
}

/// Async, exit-code-preserving CLI entrypoint supporting isolated environment and I/O
/// seams for in-process `#[tokio::test]` execution without spawning subprocesses.
///
/// Live `Command::Mcp` JSON-RPC framing continues binding `tokio::io::stdin()`/`stdout()`
/// via `McpServer::run_stdio`; pre-stdio flag/env validation runs through this entrypoint.
pub(crate) async fn run_cli_with_io<I, S>(
    args: I,
    env: &CliEnv,
    stdout: &mut (dyn Write + Send),
    stderr: &mut (dyn Write + Send),
    clap_output: ClapErrorOutput,
    drivers_override: Option<Vec<Arc<dyn AgentDriver>>>,
) -> i32
where
    I: IntoIterator<Item = S>,
    S: Into<OsString> + Clone,
{
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(clap_err) => {
            return match clap_output {
                ClapErrorOutput::Native => {
                    let _ = clap_err.print();
                    clap_err.exit_code()
                }
                #[cfg(test)]
                ClapErrorOutput::Plain => {
                    let rendered = clap_err.render().to_string();
                    if !clap_err.use_stderr() {
                        let _ = stdout.write_all(rendered.as_bytes());
                        let _ = stdout.flush();
                        0
                    } else {
                        let _ = stderr.write_all(rendered.as_bytes());
                        let _ = stderr.flush();
                        2
                    }
                }
                #[cfg(test)]
                ClapErrorOutput::Ansi => {
                    let rendered = clap_err.render().ansi().to_string();
                    if !clap_err.use_stderr() {
                        let _ = stdout.write_all(rendered.as_bytes());
                        let _ = stdout.flush();
                        0
                    } else {
                        let _ = stderr.write_all(rendered.as_bytes());
                        let _ = stderr.flush();
                        2
                    }
                }
            };
        }
    };

    match dispatch(cli, env, stdout, stderr, drivers_override).await {
        Ok(()) => 0,
        Err(err) => {
            let _ = writeln!(stderr, "error: {err}");
            let _ = stderr.flush();
            1
        }
    }
}

#[tokio::main]
async fn main() {
    init_stderr_tracing();
    let mut stdout = std::io::stdout();
    let mut stderr = std::io::stderr();
    let code = run_cli_with_io(
        std::env::args_os(),
        &CliEnv::os(),
        &mut stdout,
        &mut stderr,
        ClapErrorOutput::Native,
        None,
    )
    .await;
    if code != 0 {
        std::process::exit(code);
    }
}

async fn dispatch(
    cli: Cli,
    env: &CliEnv,
    stdout: &mut (dyn Write + Send),
    stderr: &mut (dyn Write + Send),
    drivers_override: Option<Vec<Arc<dyn AgentDriver>>>,
) -> Result<(), String> {
    if matches!(cli.command, Command::Version) {
        return commands::run_version(stdout, cli.json);
    }

    let home_dir = commands::resolve_home_dir(cli.home, env)?;
    let socket_path = commands::resolve_socket_path(cli.socket, &home_dir, env);
    let client = UdsClient::new(socket_path.clone());

    match cli.command {
        Command::Version => unreachable!(),
        Command::Serve => {
            let drivers = drivers_override.unwrap_or_else(registered_drivers);
            commands::run_serve(home_dir, socket_path, drivers).await
        }
        Command::Mcp {
            scoped,
            mailbox_profile,
        } => {
            if !scoped && matches!(mailbox_profile, CliMailboxProfile::SelfOnly) {
                return Err("--mailbox-profile self-only requires --scoped".to_owned());
            }
            commands::run_mcp(scoped, mailbox_profile.into(), socket_path, env).await
        }
        Command::Drivers
        | Command::Driver {
            action: DriverCmd::List | DriverCmd::Doctor,
        } => {
            let drivers = drivers_override.unwrap_or_else(registered_drivers);
            commands::run_driver_list(stdout, cli.json, &socket_path, drivers).await
        }
        Command::Role { action } => match action {
            RoleCmd::List { workspace } => {
                commands::run_role_list(stdout, cli.json, &client, workspace).await
            }
            RoleCmd::Show { name, workspace } => {
                commands::run_role_show(stdout, cli.json, &client, &name, workspace).await
            }
        },
        Command::Session { action } => match action {
            SessionCmd::Start {
                workspace,
                driver,
                role,
                instructions_name,
                instructions_text,
                parent,
                model,
                effort,
                access,
                approval_policy,
                output_schema,
                allow_delegation,
                mailbox_tools,
                max_delegation_depth,
                allow_actor_collaboration,
                context_refs,
            } => {
                commands::run_session_start(
                    stdout,
                    stderr,
                    env,
                    cli.json,
                    &client,
                    workspace,
                    driver,
                    role,
                    instructions_name,
                    instructions_text,
                    parent,
                    model,
                    effort,
                    access.map(Into::into),
                    approval_policy.map(Into::into),
                    output_schema,
                    allow_delegation,
                    mailbox_tools.map(Into::into),
                    max_delegation_depth,
                    allow_actor_collaboration,
                    context_refs,
                )
                .await
            }
            SessionCmd::List {
                parent,
                root,
                status,
                workspace,
                context_ref,
            } => {
                commands::run_session_list(
                    stdout,
                    cli.json,
                    &client,
                    parent,
                    root,
                    status,
                    workspace,
                    context_ref,
                )
                .await
            }
            SessionCmd::Get { session_id } => {
                commands::run_session_get(stdout, cli.json, &client, &session_id).await
            }
            SessionCmd::Activity { session_id } => {
                commands::run_session_activity(stdout, cli.json, &client, &session_id).await
            }
            SessionCmd::Resume {
                session_id,
                model,
                effort,
                access,
                approval_policy,
            } => {
                commands::run_session_resume(
                    stdout,
                    cli.json,
                    &client,
                    &session_id,
                    model,
                    effort,
                    access.map(Into::into),
                    approval_policy.map(Into::into),
                )
                .await
            }
            SessionCmd::Close { session_id } => {
                commands::run_session_close(stdout, cli.json, &client, &session_id).await
            }
            SessionCmd::Purge { session_id } => {
                commands::run_session_purge(stdout, cli.json, &client, &session_id).await
            }
            SessionCmd::Wait {
                session_ids,
                mode,
                timeout_ms,
                waiter,
            } => {
                commands::run_session_wait(
                    stdout,
                    cli.json,
                    &client,
                    session_ids,
                    mode.into(),
                    timeout_ms,
                    waiter,
                )
                .await
            }
            SessionCmd::Turn {
                session_id,
                text,
                effort,
                output_schema,
            } => {
                commands::run_session_turn(
                    stdout,
                    cli.json,
                    &client,
                    &session_id,
                    text,
                    effort,
                    output_schema,
                )
                .await
            }
            SessionCmd::Turns { session_id } => {
                commands::run_session_turns(stdout, cli.json, &client, &session_id).await
            }
            SessionCmd::TurnGet {
                session_id,
                turn_id,
            } => {
                commands::run_session_turn_get(stdout, cli.json, &client, &session_id, &turn_id)
                    .await
            }
            SessionCmd::TurnResult {
                session_id,
                turn_id,
            } => {
                commands::run_session_turn_result(stdout, cli.json, &client, &session_id, &turn_id)
                    .await
            }
            SessionCmd::Interrupt {
                session_id,
                turn_id,
            } => {
                commands::run_session_interrupt(stdout, cli.json, &client, &session_id, &turn_id)
                    .await
            }
            SessionCmd::Timeline {
                session_id,
                page_token,
                limit,
            } => {
                commands::run_session_timeline(
                    stdout,
                    cli.json,
                    &client,
                    &session_id,
                    page_token,
                    limit,
                )
                .await
            }
            SessionCmd::Events {
                session_id,
                after,
                max_events,
            } => {
                commands::run_session_events(
                    stdout,
                    cli.json,
                    &client,
                    &session_id,
                    after,
                    max_events,
                )
                .await
            }
            SessionCmd::Interactions { session_id, all } => {
                commands::run_session_interactions(stdout, cli.json, &client, &session_id, all)
                    .await
            }
            SessionCmd::Answer {
                session_id,
                interaction_id,
                turn_id,
                session_generation,
                expected_interaction_revision,
                expected_session_revision,
                decision_id,
                payload,
            } => {
                commands::run_session_answer(
                    stdout,
                    cli.json,
                    &client,
                    &session_id,
                    &interaction_id,
                    turn_id,
                    session_generation,
                    expected_interaction_revision,
                    expected_session_revision,
                    decision_id,
                    payload,
                )
                .await
            }
            SessionCmd::MailboxSend {
                session_id,
                body,
                kind,
                subject,
                from,
            } => {
                commands::run_mailbox_send(
                    stdout,
                    cli.json,
                    &client,
                    &session_id,
                    kind.into(),
                    body,
                    subject,
                    from,
                )
                .await
            }
            SessionCmd::MailboxRead {
                session_id,
                after,
                limit,
            } => {
                commands::run_mailbox_read(stdout, cli.json, &client, &session_id, after, limit)
                    .await
            }
        },
        Command::Workspace { action } => match action {
            WorkspaceCmd::Lease {
                workspace,
                session_id,
            } => {
                commands::run_workspace_lease(stdout, cli.json, &client, workspace, session_id)
                    .await
            }
            WorkspaceCmd::Transfer {
                workspace,
                from,
                to,
            } => {
                commands::run_workspace_transfer(stdout, cli.json, &client, workspace, from, to)
                    .await
            }
            WorkspaceCmd::Release {
                workspace,
                session_id,
            } => {
                commands::run_workspace_release(stdout, cli.json, &client, workspace, session_id)
                    .await
            }
        },
        Command::Artifact { action } => match action {
            ArtifactCmd::Read {
                artifact_id,
                offset,
                max_bytes,
            } => {
                commands::run_artifact_read(
                    stdout,
                    cli.json,
                    &client,
                    &artifact_id,
                    offset,
                    max_bytes,
                )
                .await
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn composition_root_registers_all_tier1_drivers() {
        let drivers = registered_drivers();
        let ids: Vec<&str> = drivers.iter().map(|d| d.driver_id()).collect();
        assert_eq!(
            ids,
            vec![
                "codex-app",
                "claude-wire",
                "agy-acp",
                "grok-acp",
                "zcode-app"
            ]
        );
    }

    #[test]
    fn cli_version_matches_v_prefixed_core_version() {
        let expected_version = format!("v{}", dolgorae_core::CORE_VERSION);
        assert_eq!(CLI_VERSION, expected_version);
        assert_eq!(
            Cli::command().render_version(),
            format!("dolgorae {expected_version}\n")
        );
    }

    #[tokio::test]
    async fn cli_version_flags_and_subcommand_emit_consistent_v_prefixed_version() {
        let env = CliEnv::from_map(std::iter::empty::<(&str, &str)>());
        let expected_version = format!("v{}", env!("CARGO_PKG_VERSION"));
        let expected_human = format!("dolgorae {expected_version}\n");

        for args in [
            &["dolgorae", "--version"][..],
            &["dolgorae", "-V"][..],
            &["dolgorae", "version"][..],
        ] {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let code = run_cli_with_io(
                args.iter().copied(),
                &env,
                &mut out,
                &mut err,
                ClapErrorOutput::Plain,
                None,
            )
            .await;
            assert_eq!(code, 0, "cli {args:?} failed");
            assert_eq!(
                String::from_utf8_lossy(&out),
                expected_human,
                "unexpected stdout for {args:?}"
            );
            assert!(
                err.is_empty(),
                "expected empty stderr for {args:?}, got: {}",
                String::from_utf8_lossy(&err)
            );
        }

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "version", "--json"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 0, "cli version --json failed");
        assert!(
            err.is_empty(),
            "expected empty stderr for version --json, got: {}",
            String::from_utf8_lossy(&err)
        );
        let payload: serde_json::Value =
            serde_json::from_slice(&out).expect("version --json stdout valid JSON");
        assert_eq!(payload["name"], serde_json::json!("dolgorae"));
        assert_eq!(payload["version"], serde_json::json!(expected_version));
        assert_eq!(payload["api_version"], serde_json::json!("v2"));
    }

    #[test]
    fn cli_env_seam_resolves_home_and_socket_without_std_env_mutation() {
        let empty = CliEnv::from_map(std::iter::empty::<(&str, &str)>());
        assert!(commands::resolve_home_dir(None, &empty).is_err());

        let env = CliEnv::from_map([
            ("HOME", "/virtual/home"),
            ("DOLGORAE_HOME", "/virtual/dolgorae"),
            ("DOLGORAE_SOCKET", "/virtual/sock/d.sock"),
        ]);
        let home = commands::resolve_home_dir(None, &env).expect("home from DOLGORAE_HOME");
        assert_eq!(home, PathBuf::from("/virtual/dolgorae"));
        assert_eq!(
            commands::resolve_socket_path(None, &home, &env),
            PathBuf::from("/virtual/sock/d.sock")
        );

        let home_only = CliEnv::from_map([("HOME", "/virtual/home")]);
        let fallback_home = commands::resolve_home_dir(None, &home_only).expect("home from HOME");
        assert_eq!(fallback_home, PathBuf::from("/virtual/home/.dolgorae"));
        assert_eq!(
            commands::resolve_socket_path(None, &fallback_home, &home_only),
            PathBuf::from("/virtual/home/.dolgorae/run/dolgorae.sock")
        );
    }

    #[tokio::test]
    async fn run_cli_with_io_preserves_exit_codes_and_ansi_mode() {
        let env = CliEnv::from_map([("DOLGORAE_HOME", "/tmp/dgt-cli-unit-nonexistent")]);

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "--help"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 0);
        assert!(String::from_utf8(out).unwrap().contains("Usage:"));
        assert!(err.is_empty());

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "--version"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 0);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            format!("dolgorae v{}\n", dolgorae_core::CORE_VERSION)
        );
        assert!(err.is_empty());

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "--json", "version"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 0);
        let v: serde_json::Value = serde_json::from_slice(&out).expect("valid version JSON");
        assert_eq!(v["version"], format!("v{}", dolgorae_core::CORE_VERSION));
        assert!(err.is_empty());

        // Parse/usage errors return exit code 2; ANSI is omitted in Plain mode
        // and emitted in Ansi mode (production uses ClapErrorOutput::Native).
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "--bogus"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 2);
        assert!(out.is_empty());
        let plain_err = String::from_utf8(err).unwrap();
        assert!(plain_err.contains("--bogus"));
        assert!(!plain_err.contains("\x1b["));

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "--bogus"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Ansi,
            None,
        )
        .await;
        assert_eq!(code, 2);
        assert!(out.is_empty());
        assert!(String::from_utf8(err).unwrap().contains("\x1b["));

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "session", "start"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 2);
        assert!(String::from_utf8(err).unwrap().contains("--workspace"));

        // Post-parse runtime validation errors return exit code 1.
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            [
                "dolgorae",
                "session",
                "start",
                "--workspace",
                "/tmp",
                "--instructions-name",
                "only-name",
            ],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 1);
        assert!(out.is_empty());
        let err_text = String::from_utf8(err).unwrap();
        assert!(err_text.starts_with("error: "));
        assert!(err_text.contains("--instructions-name"));

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "mcp", "--mailbox-profile", "self-only"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 1);
        assert!(out.is_empty());
        let err_text = String::from_utf8(err).unwrap();
        assert!(err_text.starts_with("error: "));
        assert!(err_text.contains("--scoped"));

        // UDS / execution errors also return exit code 1.
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_cli_with_io(
            ["dolgorae", "session", "get", "x"],
            &env,
            &mut out,
            &mut err,
            ClapErrorOutput::Plain,
            None,
        )
        .await;
        assert_eq!(code, 1);
        assert!(out.is_empty());
        let err_text = String::from_utf8(err).unwrap();
        assert!(err_text.starts_with("error: "));
    }
}
