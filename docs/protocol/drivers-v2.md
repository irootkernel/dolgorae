# Dolgorae v2 Tier-1 Driver Protocol Mappings

This document records the local CLI wire protocols, behavioral quirks, live
characterization matrices, and offline test-fake discrepancies for the five
Tier-1 structured drivers in `crates/drivers/`. Every driver implements
`dolgorae_spi::AgentDriver` and `DriverSession`, keeps native ID and permission
grant mappings private, and exposes only opaque `String` IDs and
`NormalizedEvent` values across `dolgorae-spi`.

## 1. `driver-codex-app` — Codex (`codex-cli 0.172.0`)

- **Invocation**: `codex app-server --stdio`
- **Framing**: Codex omits `"jsonrpc": "2.0"` on stdout responses and
  notifications (for example, `{"id":1,"result":{...}}` and
  `{"method":"configWarning","params":...,"emittedAtMs":...}`). Parsers must not
  require a `"jsonrpc"` field.
- **Handshake**:
  1. Request `initialize`:
     `{"id":1,"method":"initialize","params":{"clientInfo":{"name":"dolgorae","version":"0.2.0"},"capabilities":{"experimentalApi":true}}}`
     returns `{userAgent, codexHome, platformFamily, platformOs}`.
  2. Notification `initialized`: `{"method":"initialized"}`.
  3. Account and MCP status RPCs (`account/read`, `account/rateLimits/read`,
     `mcpServerStatus/list`) succeed immediately after `initialized`, before
     `thread/start`. `driver-codex-app` calls `account/read` (`{}`)
     before `thread/start` and `thread/resume`, mapping `chatgpt` and
     `chatgptAuthTokens` to `AuthMode::Subscription`, rejecting explicit
     `apiKey` (`AuthMode::UsageBilled`) with `DriverErrorKind::Auth`
     (`native_code = "apiKey"`), reporting `account: null` with
     `requiresOpenaiAuth: true` as `AuthMode::LoginRequired`, falling back to
     `AuthMode::Unknown` (`unverified`) on unrecognized `account.type` values or
     JSON-RPC `-32601`, and failing closed on other RPC or transport errors.
- **Session lifecycle**:
  - `thread/start`: accepts `model`, `cwd`, `sandbox` (`"read-only" | "workspace-write" | "danger-full-access"`),
    `approvalPolicy` (`"untrusted" | "on-request" | "never"` or
    `{"granular": {...}}`), `approvalsReviewer`, `developerInstructions`,
    `baseInstructions`, `config`, `ephemeral`, `modelProvider`, `personality`,
    `serviceTier`, `sessionStartSource`, and `threadSource`. The response
    returns `thread`, `cwd`, `model`, `modelProvider`, `reasoningEffort`,
    `approvalPolicy`, `approvalsReviewer`, `sandbox` (camelCase `SandboxPolicy`:
    `{type: "readOnly" | "workspaceWrite" | "dangerFullAccess" | "externalSandbox", ...}`),
    `instructionSources`, `runtimeWorkspaceRoots`, `disabledPluginIds`, and
    `multiAgentMode`.
  - **Constraints and effective settings (`TASK-124`)**: when `SessionConstraints`
    is empty, `driver-codex-app` emits the exact legacy `thread/start` parameters
    (no `ephemeral` key and no `config.sandbox_workspace_write` block). When
    constraints are requested under `workspace-write`, `driver-codex-app` merges
    `sandbox_workspace_write` (`writable_roots: []`, `exclude_slash_tmp`,
    `exclude_tmpdir_env_var`, `network_access`) with `mcp_servers` inside one
    `config` object, and passes `ephemeral: true` on `thread/start` when
    `non_persistent_history` is requested. It parses the returned `cwd`, `model`,
    `reasoningEffort`, `approvalPolicy`, `sandbox` (requiring `writableRoots` to
    be empty or equal to `cwd` before reporting `write_scope = workspace_only`),
    and `thread.ephemeral` (live-verified on Codex `0.172.0` in `TASK-127`)
    into `EffectiveSettings`, reporting `value: null` with
    `unverified` when `thread.ephemeral` is omitted so `required: true` fails
    closed. When a session requests a specific per-turn `effort` that differs
    from `thread/start`'s default `reasoningEffort`, `effective_settings.effort`
    reports the requested value as `unverified` for turns (turns read the
    session spec). It computes `driver_binary` (`path`, streaming `sha256`,
    `version` — normalizing `initialize.userAgent` to `"codex-cli <version>"`
    when `probe()` has not run so version and `qualified` match with or without
    a prior `probe()` — and `qualified`)
    via `dolgorae-driver-runtime` without extra subprocess spawns, validates
    requested constraints (failing `required: true` mismatches with
    `DriverError::Unsupported` and marking optional mismatches `unverified`),
    and advertises `qualified_versions: ["0.172.0"]` (`TASK-127`).
  - **Tool surface, configuration isolation, and web search (`TASK-125`,
    live-aligned in `TASK-127`)**:
    when `SessionConstraints` is empty, `driver-codex-app` skips `config/read`,
    `mcpServerStatus/list`, and `skills/list` and emits the exact legacy
    `thread/start` and `thread/resume` parameters. When `config_isolation` is
    `true` or `tool_surface` is set, the driver queries `config/read`
    (`{"cwd": workspace}`) first to read the exact effective user and
    project-layer `config.mcp_servers` keys (avoiding `invalid transport`
    errors from attempting to disable bundled plugin or hosted connector
    entries that do not exist in `config.toml`), falling back on `-32601` to
    paginated `mcpServerStatus/list` (up to 16 pages, filtering out entries
    with non-null `pluginId` or `httpOrigin`), and merges per-thread overrides
    into the single `config` object. Any classified JSON-RPC error from
    `config/read` or `mcpServerStatus/list` (other than `-32601` fallback on
    `config/read`) or pagination truncation beyond 16 pages preserves
    already-discovered disables and fails closed to `unverified` (`501
    DRIVER_UNSUPPORTED` when `required: true`, proceeding `unverified` when
    `required: false`), while transport, exit, or timeout failures abort
    creation:
    - `tool_surface` (`none` or `workspace_files`): sets
      `features.{shell_tool, unified_exec, shell_snapshot, plugins, apps} = false`,
      `apps._default.enabled = false`, `agents.enabled = false`, disables
      unallowed ambient user MCP servers via `config.mcp_servers.<name>.enabled
      = false`, and sets `web_search = "disabled"` unless `web_search`
      explicitly requests `true`.
      `native_tools: full` keeps native tools (`shell`, `agents`, `web_search`)
      enabled (`form: unrestricted`) while disabling unallowed ambient user MCP
      servers plus bundled `plugins`/`apps` (`apps._default.enabled = false`). Dolgorae's
      auto-injected internal `"dolgorae"` mailbox MCP server is governed by
      delegation policy (`allow_delegation` / `parent_session_id`) and is
      excluded from `allowed_mcp_servers` filtering and reporting. Because
      `apply_patch` and `functions.exec` remain declared, restricted surfaces
      report `form: contained`, `enforcer: provider`, and
      `remaining_native_tools: ["apply_patch", "functions.exec"]` (plus
      `"web_search"` when enabled). `native_tools: none` under
      `workspace_write` (where `apply_patch` can modify files) and incomplete
      ambient MCP discovery fail closed to `unverified`
      (`required: true` returns `DriverError::Unsupported`). Attaching a
      caller-declared MCP server does not by itself downgrade `tool_surface` to
      `unverified` (external MCP side effects are reported separately on
      `mcp_servers` per `docs/specs/README.md` §13.3/§13.6); `TASK-127` live
      verification on `codex-cli 0.172.0` confirmed that `functions.exec`
      exposes no direct filesystem, process, or network APIs in its V8 isolate
      (`tools`/`ALL_TOOLS` contain only mediated host handles such as
      `apply_patch`, `view_image`, and declared caller MCP tools, with shell,
      sub-agents, web search, user MCPs, plugins, and apps absent), so
      `tool_surface` remains `dolgorae_enforced`.
    - `config_isolation`: `value: true` sets
      `features.{hooks, plugins, apps, memories} = false`,
      `apps._default.enabled = false`, and disables every ambient user MCP
      server not in caller-injected `spec.mcp_servers`, reporting Group 1
      (`dolgorae_enforced` when ambient MCP discovery completes without
      truncation or JSON-RPC error, or `unverified` otherwise). It reads
      `instructionSources` and `disabledPluginIds` from the thread response and
      runs best-effort `skills/list` for Group 2 (swallowing only classified
      JSON-RPC errors while propagating transport, exit, or timeout failures),
      reporting `provider_reported` only when both `instructionSources` and
      `skills/list` succeed (else `unverified`) while leaving
      `~/.codex/AGENTS.md` and skills present (`isolated: false`) without
      failing `required: true`. `value: false` sends no isolation overrides and
      skips `skills/list`.
    - `web_search`: `false` sets `config.web_search = "disabled"` and `true`
      sets `config.web_search = "live"`. `driver-codex-app` advertises
      `features.web_tool_mode = WebToolMode::SearchAndFetch` (live-verified via
      `openPage` in `TASK-127`). If the response echoes a recognized
      `webSearch` or `web_search` value (`bool` or `"disabled" | "live" |
      "cached" | "indexed"`), that value is reported as `provider_reported`; an
      unrecognized non-null value fails closed to `unverified`; when absent or
      `null`, an applied per-thread override reports `dolgorae_enforced`. An
      unremovable `web_search` tool follows the three-way decoupling rule
      (`web_search: { value: false, required: false }` marks only `web_search`
      `unverified` without downgrading `tool_surface` or `network_access`).
    - Caller-supplied `mcp_servers`: entries with `name != "dolgorae"` are
      injected into `config.mcp_servers.<name>` with `"enabled": true` after
      any ambient `{ "enabled": false }` disables so a caller server overrides
      a disabled ambient server of the same name while keeping unconstrained
      `"dolgorae"` payloads unchanged. When caller-declared servers exist, the
      driver queries paginated `mcpServerStatus/list` with `{ "threadId":
      thread_id }` immediately after `thread/start` or `thread/resume`, verifies
      that every declared server is present with `toolsError == null`, a
      `tools` object, and `runtimeStatus` absent/`null` or `"connected"`, and
      records `{ name, attached: true, tool_count,
      runs_outside_provider_sandbox: true }` in `effective_settings.mcp_servers`
      (`provider_reported`). Any attach failure, classified JSON-RPC error
      (such as `-32601` or `-32000`), or 16-page truncation shuts down the
      child process and returns `DriverError::Unsupported` before a turn runs,
      while transport, process exit, or timeout errors shut down the child and
      propagate their underlying `DriverError`. When no caller-declared servers
      are present, no post-start `mcpServerStatus/list` RPC is sent and
      `effective_settings.mcp_servers` reports `dolgorae_enforced([])`.
    - Read-only roots (`TASK-135`): `codex-cli 0.172.0` exposes no native
      read-only root attachment parameter on `thread/start` or `thread/resume`
      (row 19), and `driver-codex-app` advertises `features.read_roots =
      Some(false)`. When `constraints.read_roots` is omitted or empty (`[]`),
      `thread/start` and `thread/resume` parameters stay unchanged and
      `effective_settings.read_roots` reports `dolgorae_enforced([])`. When a
      non-empty `read_roots` list is requested, `build_effective` reports
      `read_roots: { value: null, evidence: "unverified" }` alongside
      `read_scope: { value: null, evidence: "unverified" }`; `required: true`
      fails before any turn runs with `DriverError::Unsupported` (`501
      DRIVER_UNSUPPORTED`, plus child shutdown for direct driver callers and a
      pre-spawn `CoreEngine` gate), while `required: false` proceeds with
      `"evidence": "unverified"` and no wire parameter changes.
  - `thread/resume`: requires `threadId`; accepts `model`, `cwd`, `sandbox`,
    `approvalPolicy`, `approvalsReviewer`, `developerInstructions`,
    `baseInstructions`, `config`, and `excludeTurns`. Resuming an ephemeral
    thread returns JSON-RPC error `-32600` (`no rollout found for thread id`).
- **Turn execution**:
  - `turn/start`: requires `threadId` and `input: [{"type":"text","text":"..."}]`;
    accepts `effort` (`"low" | "medium" | "high" | "xhigh" | "ultra"`),
    `outputSchema` (`native_output_schema = true`), `model`, `cwd`,
    `approvalPolicy`, and `sandboxPolicy`.
  - `turn/interrupt`: `{threadId, turnId}` returns `{}` and ends the active
    turn with `turn/completed` (`status: "interrupted"`).
- **Streaming notifications**:
  - `thread/status/changed`, `turn/started` (`turn.status: "inProgress"`),
    `turn/completed`, `hook/started`, `hook/completed`, `item/started`,
    `item/completed`, `item/agentMessage/delta`,
    `item/commandExecution/outputDelta`, `item/fileChange/outputDelta`,
    `item/fileChange/patchUpdated`, `item/reasoning/textDelta`,
    `item/reasoning/summaryTextDelta`, `item/plan/delta`,
    `item/mcpToolCall/progress`, `mcpServer/startupStatus/updated`,
    `turn/moderationMetadata`, `thread/tokenUsage/updated`, `account/updated`,
    `account/rateLimits/updated`, `thread/compacted`, `error`
    (`{error: {message, codexErrorInfo, additionalDetails}, threadId, turnId, willRetry}`),
    `serverRequest/resolved`, and `configWarning`. Process exit emits
    `NormalizedEvent::SessionClosed`.
  - `ThreadItem` includes `userMessage`, `agentMessage`, `commandExecution`,
    `fileChange`, `mcpToolCall`, `webSearch` (`{id, query, action, results}`
    where `action` is `search | openPage | findInPage | other`), `imageView`
    (`{id, path}`), `collabAgentToolCall`, `subAgentActivity`, `reasoning`,
    `plan`, and `contextCompaction`. `driver-codex-app` maps `commandExecution`,
    `fileChange`, `mcpToolCall`, `webSearch`, and `imageView` items to
    `NormalizedEvent::ToolActivity` with the additive `TASK-136` fields
    (`mcp_server`, `paths_read`, `paths_written`, `query`, `urls`, `outcome`,
    and `denied` for `declined` items; any subsequent provider `declined` item
    completion is recorded under its provider item ID separately from Core's
    `interaction:<interaction_id>` denied-interaction record).
- **Reverse `ServerRequest` messages** (native integer/string JSON-RPC `id`
  mapped privately to opaque `interaction_id: String`; reply
  `{"id": req_id, "result": {...}}`):
  - `item/commandExecution/requestApproval` -> `InteractionKind::CommandApproval`
    (live Codex `0.172.0` sends `command` as a shell string such as
    `"/bin/zsh -lc '...'"`, not an argv array; schema-declared decisions:
    `"accept" | "acceptForSession" | "decline" | "cancel" | {"acceptWithExecpolicyAmendment": ...}`;
    `"decline"` and `"cancel"` were live-observed, while `"accept"`,
    `"acceptForSession"`, and execpolicy amendments are schema-declared and
    `unobserved` live).
  - `item/fileChange/requestApproval` -> `InteractionKind::FileChangeApproval`
    (file paths arrive on preceding `item/started` `fileChange`; approval carries
    `itemId` and `grantRoot`; schema-declared and driver-encoded decisions in
    `crates/drivers/driver-codex-app/src/protocol.rs`: `"accept" | "acceptForSession" | "decline" | "cancel"`;
    outside-workspace prompting was live-observed on 2026-11-28, while live
    wire reply verification was performed only on `item/commandExecution/requestApproval`
    and all four `fileChange` reply variants remain `unobserved` live).
  - `item/permissions/requestApproval` -> `InteractionKind::PermissionRequest`
    (human-readable labels only; native `AdditionalFileSystemPermissions` and
    `AdditionalNetworkPermissions` stay inside the driver; schema-declared
    reply `{permissions, scope: "turn" | "session"}`; current driver decline
    encoding `{"permissions": {}, "scope": "turn"}` comes from
    `crates/drivers/driver-codex-app/src/protocol.rs` and was `unobserved` live).
  - `item/tool/requestUserInput` -> `InteractionKind::UserQuestion` (`isSecret`
    sets `is_secret = true` and `protected = true`; schema-declared reply
    `{answers: {<q_id>: {answers: [...]}}}`; current driver cancel/decline
    encoding `{"answers": {}}` comes from
    `crates/drivers/driver-codex-app/src/protocol.rs` and was `unobserved` live).
  - `mcpServer/elicitation/request` -> `InteractionKind::McpElicitation`
    (schema-declared reply `{action: "accept" | "decline" | "cancel", content?}`;
    `unobserved` live). Missing wire `serverName` maps to `server_name: ""`
    (display title `"MCP elicitation from mcp"`) so malformed requests never
    match the `allow` rule. When `server_name` matches a caller-declared server
    or Dolgorae's injected `"dolgorae"` mailbox server and the request is
    approval-only (not `mode: "url"` and `requestedSchema` is absent or an
    object with empty/absent `properties` and `required`), `driver-codex-app`
    enforces the `allow` rule (`mcp_allow_enforcer: "dolgorae"`) by replying
    `{action: "accept"}` directly without inserting a pending interaction or
    emitting `InteractionRequested` / `InteractionResolved`. Form-input and URL
    elicitations continue through normal `ApprovalPolicy` evaluation.
  - Additional schema-declared server requests (`unobserved` live):
    `item/tool/call`, `account/chatgptAuthTokens/refresh`,
    `attestation/generate`, and legacy `applyPatchApproval` /
    `execCommandApproval`.
  - `error` notifications (`{error: {message, codexErrorInfo, additionalDetails}, threadId, turnId, willRetry}`) and JSON-RPC error responses are classified into `DriverErrorKind` while preserving the original `native_code`, falling back to `provider_error_unknown` for unobserved codes.
  - Unexpected stdout EOF or child exit closes any open turn with `NormalizedEvent::TurnCompleted` (`status = failed`) before emitting `NormalizedEvent::SessionClosed`.
  - `DriverSession::close` awaits `SupervisedProcess::shutdown` for every caller and returns `ExitProof` (leader exit status and whether the process group is empty).
  - `send_turn` enforces the single-active-turn and failed-submission invariants and sets `TurnAck.effort_applied = Some(true)` whenever a per-turn effort is supplied.
- **Stdio MCP injection (zero secrets in `argv`)**:
  - Actor tokens and MCP environment values must never appear in CLI flags
    (`-c`). `driver-codex-app` sends `mcp_servers` over stdin JSON-RPC inside
    `thread/start` and `thread/resume` `config.mcp_servers`.

## 2. `driver-claude-wire` — Claude Code (`2.1.339`)

- **Invocation**:
  ```text
  claude -p --verbose \
    --input-format stream-json \
    --output-format stream-json \
    --include-partial-messages \
    --replay-user-messages \
    --permission-prompts host \
    --permission-prompt-tool stdio \
    --permission-mode manual \
    --strict-mcp-config --mcp-config '<0600-file-in-0700-dir>'
  ```
- **Observed runtime quirks**:
  1. `--verbose` is mandatory with `-p --output-format stream-json`; omitting it
     exits with code 1.
  2. Both `--permission-prompts host` and `--permission-prompt-tool stdio` are
     accepted and required together to receive reverse `can_use_tool` control
     requests on stdio. Omitting `--permission-prompt-tool stdio` causes
     unapproved tool calls to fail without sending `can_use_tool`. Passing
     `--permission-mode manual` reports `"permissionMode": "default"` inside
     `system` (`subtype: "init"`).
  3. Always pass `--strict-mcp-config --mcp-config <path>` pointing to a `0600`
     file inside a `0700` private temporary directory (removed on `close()` and
     `Drop`). Inline JSON secrets in `argv` are forbidden. Because
     `--mcp-config` is variadic (`<configs...>`), never place a positional
     prompt directly after it.
  4. Never pass `--bare` for subscription logins (it skips OAuth and keychain
     and forces `ANTHROPIC_API_KEY`), and do not use `--safe-mode` when caller
     MCP servers are needed (it disables caller MCP servers).
  5. Supported flags include `--setting-sources ""`, `--restricted`,
     `--tools <list>`, `--disallowedTools <list>`, `--allowedTools <list>`,
     `--add-dir <dirs...>`, `--no-session-persistence`, `--json-schema <schema>`
     (`native_output_schema = true`, exposing an internal `StructuredOutput`
     tool), `--append-system-prompt`, `--system-prompt`, `--session-id <uuid>`,
     `--resume <session_id>`, `--effort <low|medium|high|xhigh|max>`,
     `--model <alias|id>`, and `--permission-mode` (`acceptEdits`, `auto`,
     `bypassPermissions`, `manual`, `dontAsk`, `plan` listed in `--help`;
     `manual` was live-tested in stream-json sessions while the other five
     modes are `--help`-documented and `unobserved` live).
- **Wire NDJSON**:
  - **Stdin user turn**:
    `{"type":"user","message":{"role":"user","content":"..."},"parent_tool_use_id":null,"session_id":"..."}`
  - **Stdin control requests**:
    `{"type":"control_request","request_id":"<id>","request":{"subtype":"initialize"|"interrupt"|"set_permission_mode"|"set_model"|"mcp_status"|...}}`.
    `initialize` returns `control_response` (`{commands, ...}`) without emitting
    `system/init`; `system/init` arrives when the first user turn runs (and
    re-emits on subsequent turns). `mcp_status` responds before the first turn,
    initially returning `status: "pending"` for newly spawned stdio servers
    before transitioning to `status: "connected"` (with `tools: [...]`) or
    `status: "failed"` (`error: "..."`).
  - **Stdout stream**: `system` (`subtype: "init"`, carrying `apiKeySource`,
    `permissionMode`, `model`, `tools`, `mcp_servers`, `plugins`, `skills`,
    `agents`, `claude_code_version`; and `subtype: "status"`),
    `stream_event` (Anthropic raw message deltas), `assistant`, `user`
    (replayed prompts and tool results, including `tool_result_meta`), `result`
    (`subtype: "success" | "error_during_execution" | "error_*"`, `is_error`,
    `result`, `structured_output?`, `stop_reason`, `usage`, `total_cost_usd`,
    `session_id`), `rate_limit_event`, and `keep_alive`.
  - **Reverse `control_request` (`can_use_tool`)**: normalized to
    `CommandApproval` (`Bash`), `FileChangeApproval` (`Edit` / `Write` /
    `NotebookEdit` / `MultiEdit`, canonicalizing target paths via
    `canonicalize_interaction_paths` before policy evaluation), `McpElicitation`
    (`mcp__<server>__<tool>`), `UserQuestion` (`AskUserQuestion`), or
    `PermissionRequest`; may be withdrawn by `control_cancel_request`
    (`unobserved` live).
  - **Reply `control_response`**:
    - Allow:
      `{"type":"control_response","response":{"subtype":"success","request_id":"<id>","response":{"behavior":"allow","updatedInput":<object>}}}`
      (`updatedInput` is mandatory on allow; all non-question tools echo
      original `input` verbatim without injecting answer or elicitation keys,
      while `AskUserQuestion` submit attaches `answers` keyed by question text
      per vendor Agent SDK docs — `unobserved` live).
    - Deny:
      `{"type":"control_response","response":{"subtype":"success","request_id":"<id>","response":{"behavior":"deny","message":"<reason>","interrupt":false}}}`.
- **Base driver contract (`TASK-116`)**:
  - **Capabilities**: `probe()` advertises structured `DriverFeatures` via
    `DriverCapabilities::from_features` (`output_schema: NativeSessionOnly`,
    `model_scope: Session`, `effort_scope: Session`, `interactive_approval:
    Some(true)`, `mcp_injection: Some(true)`, `resume: Some(true)`,
    `non_persistent_history: Some(true)`, `read_roots: Some(true)`,
    `web_tool_mode: SearchOnly`, `workspace_file_deletion: Some(false)`).
    `DriverSession::session_capabilities()` reports session-scoped
    `model_scope`/`effort_scope`, `NativeSessionOnly` `output_schema`,
    `resume: Some(false)` when `non_persistent_history` is active (else
    `Some(true)`), and launch `default_effort`.
  - **Section 9 `output_schema_override` rule**: when a session is launched
    with `--json-schema`, a conflicting per-turn `output_schema_override` fails
    closed before turn reservation (`400 BAD_REQUEST` in `dolgorae-core` and
    `DriverError::InvalidConfig` in `driver-claude-wire`), while an identical
    override reuses the bound schema without appending duplicate prompt
    instructions. When no session `--json-schema` is bound, a per-turn
    `output_schema_override` appends `build_turn_prompt_text` schema guidance
    and `dolgorae-core` runs `validate_json_schema` on `AssistantMessage`.
  - **Turn, effort, interrupt, exit, and error invariants**: `send_turn`
    enforces single active turn (`DriverError::InvalidConfig` on overlap),
    gates `TurnStarted` on frame delivery and synchronous-rejection acceptance
    (emitting no `TurnStarted` on write failure, immediate error result, or
    pre-start EOF), and reports per-turn `effort` as `effort_applied:
    Some(false)` without failing (`None` when omitted). `interrupt_turn`
    validates `turn_id` and maps `result(subtype: "error_during_execution")` to
    `TurnTerminalStatus::Interrupted` strictly when `was_interrupted == true`
    (otherwise `Failed`), draining orphaned interactions before
    `TurnCompleted` and keeping the session usable. Denied interactions ending
    in `result(subtype: "success", is_error: false)` emit
    `TurnCompleted(Completed)`. Unexpected EOF or fatal framing errors mid-turn
    resolve pending interactions and emit `TurnCompleted(Failed)` strictly
    before `SessionClosed`; pre-init stdout EOF classifies as
    `DriverError::ProcessExited` with `stderr_tail`. Provider `error` frames
    and error `result` frames classify into `DriverErrorKind` while preserving
    `native_code` (fallback `ProviderErrorUnknown`).
- **Session constraint contract (`TASK-134`, live-verified on `claude 2.1.337` / `2.1.339` in `TASK-117` / `EPIC-030`)**:
  - **Unconstrained parity & constrained flag mapping**: sessions with default
    constraints and no declared MCP servers preserve legacy Stage-1 launch
    arguments verbatim. Constrained sessions wire `--restricted` (write/read
    scope, `read_roots`, `network_access: false`, restricted `tool_surface`),
    `--setting-sources ""` + `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`
    (`config_isolation`), `--no-session-persistence` (`non_persistent_history`,
    setting `session_capabilities.resume = Some(false)`), `--add-dir <dir>` per
    canonicalized `read_roots` entry, comma-separated `--tools` for
    `none`/`workspace_files`, comma-separated `--allowedTools mcp__<server>__*`
    for declared/internal MCP servers, and `--disallowedTools` for read-only /
    disabled web/network tools.
  - **Billing/cloud env scrubbing & two-phase `usage_billed` enforcement**:
    strips `ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`,
    `CLAUDE_CODE_USE_VERTEX`, and `CLAUDE_CODE_USE_FOUNDRY` alongside the seven
    shared API-key variables (`DENIED_API_KEY_ENV_VARS`) across `probe()`, `claude auth status --json`,
    `start_session()`, and `resume_session()`. Runs `claude auth status --json`
    before session creation/resume returns (running inside the private `0700`
    temp dir without workspace `.claude/settings.json` when `--setting-sources ""`
    or `--restricted` ignores workspace settings, and inside `spec.workspace` for
    unconstrained sessions so workspace `apiKeyHelper` is still caught without
    executing it), failing closed with `DriverErrorKind::Auth` on
    `usage_billed` and reporting `unknown` (`unverified`) when unavailable or
    unrecognized. Re-checks `system/init` `apiKeySource` when turn 1+ starts:
    if `usage_billed` appears post-creation, updates live
    `effective_settings.auth_mode`, marks the session closed (refusing further
    `send_turn`), emits `Error(Auth)` → `TurnCompleted(Failed)` →
    `SessionClosed`, and `dolgorae-core` persists live `effective_settings`
    updates via `Store::update_session_effective_settings` (also refreshed on
    every `TurnCompleted`, `SessionClosed`, and `close_session` so post-creation
    runtime reconciliations of `model`, `approval_behavior`, `auth_mode`,
    `web_search`, `tool_surface`, `write_scope`, `read_scope`,
    `network_access`, `read_roots`, `config_isolation`, and attached MCP
    `tool_count` reach the durable session snapshot).
  - **Caller `mcp_servers` verification & `read_roots` write-denial**:
    `supports_caller_mcp_attach_verification()` returns `true`; when caller MCP
    servers are declared, polls `control_request` `mcp_status` after
    `initialize` (bounded up to `INIT_TIMEOUT` at 150 ms intervals while any
    declared caller server reports `"pending"`, matching live `claude 2.1.337` / `2.1.339`)
    and validates all caller servers via `verify_attached_mcps_from_value`
    (tearing down the child and cleaning up the `0700`/`0600` config dir on
    failure), configures `--allowedTools mcp__<server>__*` (`mcp_allow_enforcer:
    "provider"`), and keeps silent driver-side fallback for approval-only
    declared/internal MCP `can_use_tool` prompts without bypassing undeclared
    ambient MCPs or form/URL elicitations. `FileChangeApproval` requests
    touching canonicalized `read_roots` are hard-denied under all approval
    policies (`Interactive`, `AutoDeny`, `AutoApproveScoped`).
  - **Live-calibrated isolation reporting, qualification & extended `ToolActivity`**:
    `TASK-117` / `EPIC-030` verified live on `claude 2.1.337` and `2.1.339` that `--setting-sources ""` +
    `--strict-mcp-config` removes user/workspace hooks, user MCP servers,
    user/marketplace plugins, AND hosted `claude.ai` connectors
    (`mcp__claude_ai_*`, leaving only `@builtin` plugins), so
    `config_isolation.group_1` reports `dolgorae_enforced` (`isolated: true`,
    `hooks_removed: true`, `plugins_removed: true`,
    `user_mcp_servers_removed: true`) and is cross-checked post-turn against
    `system/init` (`plugins`, `mcp_servers`, `tools`, downgrading to
    `unverified` if any non-builtin plugin, hosted connector, or undeclared MCP
    leaks). `config_isolation.group_2` actively disables `CLAUDE.md`/`AGENTS.md`,
    user/workspace/plugin skills, and auto-memory (`--setting-sources ""` +
    `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`) while reporting `evidence: "unverified"`
    because `claude 2.1.339` omits protocol-level instruction/memory suppression
    confirmation. `web_search` follows 3-way decoupling without downgrading
    `tool_surface`, `network_access`, or `config_isolation`. `ToolActivity`
    populates `mcp_server`, `paths_read`, `paths_written`, `query`, deduplicated
    `urls`, and `outcome: Denied` (with `denied: Some(...)`) vs `Failed`
    (`denied: None`). `QUALIFIED_VERSIONS` registers `&["2.1.339"]` (`TASK-117` / `EPIC-030`).

## 3. `driver-agy-acp` — Agy (`1.5.25`)

- **Invocation**: `agy acp --stdio --process-per-session` with child
  `current_dir(&spec.workspace)` (`TASK-114`)
  (isolation and optional flags accepted by `1.5.25`: `--gemini-dir <dir>`,
  `--include-default-customizations=false`, `--add-dir <dir>`, `--sandbox`).
- **Framing**: Standard JSON-RPC 2.0 NDJSON.
- **Handshake and session lifecycle**:
  - `initialize` (`{protocolVersion: 1, clientCapabilities: {...}, clientInfo: {name, version}}`)
    returns `protocolVersion: 1`, `agentInfo` (`name: "Antigravity ACP Server"`,
    `version: "1.5.25"` — matching plain semver `agy --version` output
    `"1.5.25"`), `authMethods` (`oauth-personal`, `oauth-business`,
    `gemini-api-key`, `agent-platform`), and `agentCapabilities` (both
    camelCase and snake_case keys: `loadSession`, `promptCapabilities`,
    `sessionCapabilities: {resume, close, load, list, additionalDirectories, fork}`,
    `mcpCapabilities: {http: true}`, `auth: {logout: {}}`, and
    `_meta.antigravity: {tier: true, systemPrompt: {append: true}, autoReview: true}`).
  - `session/new`:
    `{cwd: "<abs>", mcpServers: [...], _meta?: {"antigravity": {"systemPrompt": {"append": "..."}}}}`
    returns `{sessionId, models, modes, configOptions: [model, thought_level, mode], _meta: {antigravity: {tier: {name, id, upgradeUri}}}}`
    (still omitting `mcpServers` attach status on `1.5.25`).
    Observed `agy 1.5.25` `modes` (`currentModeId: "default"`):
    - `default`: "Ask before edits and commands, per your permission settings."
    - `accept-edits`: "Approve file edits in the workspace without asking."
    - `auto`: "Approve edits and safe commands; ask before irreversible actions."
    - `plan`: "Plan carefully before executing a task."
    Under `AccessMode::ReadOnly`, `driver-agy-acp` selects a safe advertised
    mode in order `["read-only", "read_only", "ask", "default"]` (selecting
    `"default"` on `1.5.25`, never `"plan"`, `"auto"`, or `"accept-edits"`) and
    fails closed if none is advertised. Without `--gemini-dir` isolation, user
    permission settings may pre-allow edits before ACP prompts; any edit request
    reaching `session/request_permission` is denied by `evaluate_interaction`.
  - `session/set_config_option`, `session/set_mode`, `session/set_model`,
    `session/resume`, and `session/close`.
- **Turn, cancellation, and permissions (ACP v1)**:
  - `session/prompt`: `{sessionId, prompt: [{type: "text", text: "..."}]}` ->
    `{stopReason, usage: {inputTokens, outputTokens, cachedReadTokens, cachedWriteTokens, thoughtTokens, totalTokens}}`.
  - `session/cancel`: notification `{sessionId}`; terminates the active
    `session/prompt` with `stopReason: "cancelled"` while keeping the session
    usable for subsequent turns. Clients must also answer any pending
    `session/request_permission` with `{"outcome": {"outcome": "cancelled"}}`.
  - Reverse `session/request_permission`: live `agy 1.5.25` offers two options
    (`optionId: "allow"`, `kind: "allow_once"` and `optionId: "deny"`,
    `kind: "reject_once"`); reply
    `{"outcome": {"outcome": "selected", "optionId": "..."}}` or
    `{"outcome": {"outcome": "cancelled"}}`.
  - Observed `agy 1.5.25` streaming notifications: `session/update`
    (`available_commands_update`, `config_option_update`, `usage_update`,
    `session_info_update`, `agent_thought_chunk`, `agent_message_chunk`,
    `tool_call`, `tool_call_update`); `driver-agy-acp` also defensively translates
    synthetic/unobserved `agent_message` and `error` `sessionUpdate` frames and
    `error`/`session/error` notifications when present, and classifies ACP
    JSON-RPC `-32000` authentication errors (`"Authentication required"`) as
    `DriverErrorKind::Auth` (`TASK-114`).
  - **Base contract behavior (`TASK-113`, calibrated live in `TASK-114`)**:
    - `probe()` populates structured `DriverFeatures` via
      `DriverCapabilities::from_features` (`output_schema = PromptValidated`,
      `model_scope = Session`, `effort_scope = Session`,
      `interactive_approval = Some(true)`, `mcp_injection = Some(true)`,
      `resume = Some(true)`, `non_persistent_history = Some(false)`,
      `read_roots = Some(false)` confirmed live in `TASK-114`, `web_tool_mode =
      SearchOnly`, `workspace_file_deletion = Some(false)`, and
      `qualified_versions = ["1.5.25"]` after `TASK-114`).
    - `DriverSession::session_capabilities()` reports dynamic per-session
      capabilities parsed from `initialize` (`agentCapabilities.sessionCapabilities`
      camelCase or snake_case, so `resume` is `Some(true)` or `Some(false)` per
      session rather than fixed to `probe()`) plus `session/new` /
      `session/resume` `models`, `modes`, and `configOptions` `thought_level`
      (`default_effort` and `effort_scope`).
    - **Effort persistence (`thought_level`)**: because Agy `thought_level`
      persists across turns once mutated via `session/set_config_option`,
      `driver-agy-acp` tracks the session baseline (`spec.effort` or initial
      `default_effort`) and current active value, restores the baseline when a
      subsequent turn omits `effort` (`TurnAck.effort_applied = None`), sets
      `TurnAck.effort_applied = Some(true)` when confirmed by `thought_level`
      response (`Some(false)` if clamped), and degrades per-turn `input.effort`
      to `Some(false)` without failing the turn when `thought_level` is
      unadvertised or rejected with JSON-RPC `-32601` / `-32602` (session-level
      `SessionSpec.effort` failures at creation still fail `start_session`).
    - **Submission, interrupt, error, and completion invariants**: `send_turn`
      enforces single-active-turn exclusion, gates `TurnStarted` on confirmed
      `session/prompt` stdin write completion (`written == true`, awaiting
      `write_done` in notification/permission handlers before emitting turn
      events) plus a best-effort `80 ms` synchronous-rejection heuristic window
      (`SUBMIT_ACCEPT_WINDOW`, not a strict wire invariant for slower
      asynchronous rejections) before emitting `TurnStarted` (never emitting
      `TurnStarted` on failed write or rejection within the window, and
      classifying RPC/streaming errors while preserving `native_code` with
      `provider_error_unknown` fallback), closes any written open turn with
      `TurnCompleted(Failed)` strictly before `SessionClosed` on unexpected EOF,
      and drains/cancels pending `session/request_permission` requests
      (`cancelled` wire reply + `InteractionResolved(None)`) strictly before
      `TurnCompleted` on both `session/cancel` (`TurnTerminalStatus::Interrupted`)
      and prompt completion. Defensively (not emitted on normal streamed
      `agy 1.5.25` turns in `TASK-114`), when
      `session/prompt` completes without streamed `agent_message_chunk`
      notifications, `driver-agy-acp` extracts any final answer carried on
      candidate `session/prompt` response fields or non-chunk `agent_message`
      updates (excluding thought blocks) into `NormalizedEvent::AssistantMessage`;
      when the provider ends a denied turn with `stopReason: "end_turn"` and no
      output, the driver emits no `AssistantMessage` and reports
      `TurnTerminalStatus::Completed` (never `Failed`).
  - **Session constraint contract (`TASK-133`, live-verified on `1.5.25` in `TASK-114`)**:
    - **Unconstrained legacy parity**: when `SessionConstraints` is empty,
      `driver-agy-acp` sends the exact legacy argv
      (`["acp", "--stdio", "--process-per-session"]`), preserves caller `cwd`
      in `session/new` while setting child `current_dir(&spec.workspace)` and
      canonicalizing `workspace` + `FileChangeApproval` paths via
      `canonicalize_interaction_paths` (fixing macOS `/var -> /private/var`
      `auto_approve_scoped` edit matching and parent-CWD `AGENTS.md` leakage),
      and preserves mode behavior (keeping Agy's default mode under `WorkspaceWrite`
      without switching to `accept-edits`, since `auto_approve_scoped`
      auto-approves in-workspace edits via path checks with zero caller round
      trips).
    - **Configuration isolation (`--gemini-dir`, `DF-V2-002` / `DF-V2-008`)**:
      when `config_isolation: true` is requested, `driver-agy-acp` creates an
      ephemeral `0700` directory via RAII guard (`PrivateTempDir`) and first
      tries `--gemini-dir <dir>` and `--include-default-customizations=false`,
      cleaning up the directory on `close()`, `Drop`, spawn failure,
      panic/cancellation, and handshake error. When isolation succeeds (for
      example, under Keychain silent sign-in), it honestly reports Group 1
      (`isolated: false, hooks_removed: false, plugins_removed: true,
      user_mcp_servers_removed: true`) and Group 2 (`instructions_removed:
      true, skills_removed: true`) as `unverified`. If `session/new` or
      `session/resume` fails with classified `-32000` `Auth` (observed live
      when host OAuth relies on file-backed
      `~/.gemini/antigravity-cli/antigravity-oauth-token`, because
      `--gemini-dir` moves `appDataDir` too):
      - `required: true` fails closed immediately (no retry, temp dir removed);
      - `required: false` shuts down the child, removes the temp dir, retries
        **once** without `--gemini-dir` or
        `--include-default-customizations=false`, and reports Group 1 and Group
        2 as all-`false` with `evidence: "unverified"` (never copying or
        symlinking credential files).
      Direct CLI probes and live driver tests on `agy 1.5.25` (`TASK-114`)
      confirmed three concrete boundaries: (1) direct CLI probes under Keychain
      silent sign-in confirmed `--gemini-dir <tmp>
      --include-default-customizations=false` with `current_dir(&spec.workspace)`
      excludes `~/.gemini/config/` (user rules, skills, plugins, ambient MCPs,
      and user `hooks.json`); (2) direct CLI probes under `--gemini-dir` and
      live driver test `live_agy_02c` (unisolated `ReadOnly`) confirmed
      workspace-local `.agents/hooks.json` still fires (justifying
      `hooks_removed: false` / `unverified`) while `ReadOnly`
      `session/request_permission` hard-deny still blocks `write_file` even
      when a `PreToolUse` hook returns `{"decision":"allow"}`; and (3) direct
      CLI and driver probes confirmed file-backed OAuth fails `-32000:
      Authentication required` under `--gemini-dir <tmp>` and
      `--include-default-customizations=false` alone does not exclude
      `~/.gemini/config/`. Real saved user permission grants ("Always Allow")
      under `--gemini-dir` and file-backed OAuth isolation remain tracked as
      active residual `DF-V2-008` in `docs/deferred-feedback/README.md`.
    - **Auth mode mapping**: inspects `_meta.antigravity.tier` and optional
      `authMode`/`authMethod` on `session/new` / `session/resume` before
      session creation or resume returns (failing immediately with
      `DriverErrorKind::Auth` whenever any signal indicates `usage_billed`,
      shutting down the child and removing any temp config dir), maps
      consistent subscription signals to `AuthMode::Subscription`
      (`provider_reported`), maps `login_required` to
      `AuthMode::LoginRequired`, and reports `{ value: "unknown", evidence:
      "unverified" }` when signals are missing, ambiguous, or disagree; also
      strips `GOOGLE_GENAI_USE_VERTEXAI` alongside the 7 shared API-key env vars
      on every spawn including `probe()`.
    - **Unverified boundaries, `tool_surface`, & `web_search` decoupling**:
      passes `--sandbox` when `write_scope` or `network_access: false` is
      requested, enforces restricted `tool_surface` in `decide_permission`
      across every approval policy (denying all non-MCP prompted tool requests
      under `none`, and denying prompted `execute` under
      `workspace_files`), and truthfully reports `write_scope`, `read_scope`,
      `network_access`, `non_persistent_history`, and `tool_surface` (listing
      remaining unprompted `read` in-workspace / `--add-dir` under `none`,
      `search_web`, and `invoke_subagent`) as `unverified` (`required: true`
      fails with `DriverError::Unsupported`; `required: false` proceeds with
      `unverified`). `TASK-114` confirmed live on `agy 1.5.25` (via direct CLI
      probes for `accept-edits` / empty-`--gemini-dir` network `EPERM` and
      `live_agy_03b` through `driver-agy-acp`) that `--sandbox` blocks
      outside-`$TMPDIR` and `read_roots` shell writes (and default-mode
      workspace shell writes; `accept-edits` allows workspace shell writes) but
      still permits `/tmp` and `$TMPDIR` shell writes and user-setting-dependent
      network egress, and (`live_agy_03d`) that `invoke_subagent` starts without
      prompting while child `write_file`, `run_command`, and outside-workspace
      `read_file` calls propagate to parent ACP `session/request_permission` and
      fail when denied (subagent network egress remains `unobserved`).
      `web_search` reports `provider_reported(true)` because Agy cannot remove
      `search_web` (`web_search: { value: false, required: true }` fails with
      `Unsupported`; `web_search: { value: false, required: false }` degrades
      only `web_search` to `unverified(Some(true))` without affecting other
      constraints).
    - **Read-only roots (`read_roots`, `DriverFeatures.read_roots = Some(false)`)**:
      validates and canonicalizes requested directories, passes canonical
      `--add-dir <dir>`, and hard-denies `FileChangeApproval`
      write/edit/delete/move prompts targeting `read_roots` across every
      approval policy (offline tests cover `AutoApproveScoped`, `Interactive`,
      and `AutoDeny`, including non-existent new files, symlink + `..`
      traversals, and dangling symlinks resolved up to a hop limit) while
      allowing `read` prompts inside `read_roots` under `auto_approve_scoped`.
      Reports `dolgorae_enforced([])` when omitted or empty `[]`, and honestly
      reports non-empty `read_roots` as `{ value: null, evidence: "unverified" }`
      (`unverified_null()`): `TASK-114` verified live under `AutoApproveScoped`
      (`live_agy_03c`) that `--add-dir` allows prompt-free reads while
      driver-side `FileChangeApproval` hard-denies writes, confirming Agy has
      no native read-only directory mount flag (`required: true` fails with
      `DriverError::Unsupported`; `required: false` applies `--add-dir` +
      driver-side write denial and proceeds with `unverified`).
    - **Caller MCP servers & extended `ToolActivity`**: implements silent
      `allow_once` bypass (`mcp_allow_enforcer: "dolgorae"`) only from
      provider-owned top-level/`_meta` server keys or ACP `name` (falling back
      to `title` only when `name` is absent/empty: `"Run mcp_<server>_<tool>"`
      matching longest server prefix first; never trusting model-controlled
      `rawInput`/`args`) for caller-declared servers and `"dolgorae"`
      (`kind: "other"`) while not bypassing distinct undeclared ambient MCPs or
      form/URL elicitations; `TASK-114` confirmed live on `agy 1.5.25` that
      MCP calls still use flat `mcp_<server>_<tool>` names without separate
      server-identity metadata and `session/new` silently accepts nonexistent
      MCP binaries without returning attach status, so exact declared-server /
      `"dolgorae"` or `"<server>_*"` flat-prefix collisions remain a documented
      residual (`specs` §13.6) and
      `AgyAcpDriver::supports_caller_mcp_attach_verification()` remains `false`
      (failing `CoreEngine` caller-MCP creation closed pre-spawn with `501
      DRIVER_UNSUPPORTED`). Maps non-lifecycle classified `session/new` MCP
      attach errors to `DriverError::Unsupported` and reports
      `effective_settings.mcp_servers` (`provider_reported` when structured
      status is returned, or `unverified` with `attached: true, tool_count: 0`
      on `1.5.25`'s status-less `session/new`). Populates extended
      `ToolActivity` fields (`paths_read`, `paths_written`, `mcp_server`,
      `search_web` `query` with empty `urls`, `declined` -> `Outcome::Denied` +
      `DeniedToolRequest`, and `failed` -> `Outcome::Failed`).
- **Observed runtime quirks**:
  1. **Stdio MCP `env` shape**: pass stdio entries in `session/new` `mcpServers`
     with `env` as an array of `{"name": "...", "value": "..."}` objects, not a
     JSON map.
  2. **Notification timing**: `1.5.18` emitted `available_commands_update` and
     `usage_update` interleaved during `session/new`; `1.5.20` emitted them at
     the start of the first `session/prompt`. Clients must still route
     notifications concurrently while awaiting RPC responses.
  3. **No native `outputSchema`**: ACP v1 has no `outputSchema` field on
     `session/prompt`. `driver-agy-acp` advertises `native_output_schema = false`,
     appends schema instructions via `_meta.antigravity.systemPrompt.append`,
     and `dolgorae-core` validates the final output.

## 3a. `driver-grok-acp` — Grok Build CLI v2.0 (`grok 2.0.21`)

- **Invocation**: `grok --permission-mode default agent --no-leader stdio` (with child `current_dir(&spec.workspace)`). Supersedes legacy `cursor-agent` after the 2026-11-30 Grok Build v2.0 unification (`ADR-004`).
- **Environment hygiene**: `dolgorae-driver-runtime` strips `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `CLAUDE_API_KEY`, `XAI_API_KEY`, `CURSOR_API_KEY`, `DOLGORAE_ACTOR_TOKEN`, and inherited `AQUARIUM_CONTEXT` on every `probe()`, auth-check, `start_session()`, and `resume_session()` spawn. Live `TASK-144` probes verified that `CURSOR_API_KEY` immediately overrides cached OAuth credentials on `grok 2.0.21`.
- **Pre-creation auth check**: Runs `grok whoami --format json` and `grok about --json` with scrubbed env before spawning `agent stdio` (or falls back to `unknown`/`unverified` if unavailable):
  - `whoami.isAuthenticated == true` + non-empty `about.subscriptionTier` (e.g., `"Super"`) -> `AuthMode::Subscription` (`provider_reported`).
  - `whoami.isAuthenticated == false` -> `AuthMode::LoginRequired` (`provider_reported`) or `-32000: Authentication required` on `session/new` mapped to `DriverErrorKind::Auth`.
  - Any explicit API-key / usage-billed signal -> rejected pre-creation with `DriverErrorKind::Auth`.
- **Handshake**:
  1. `initialize` (`{"protocolVersion": 1, "clientCapabilities": {}, "clientInfo": {"name": "dolgorae", "version": "..."}}`) returns `protocolVersion`, `agentCapabilities` (`loadSession: true`, `sessionCapabilities: {list, resume, close}`, `mcpCapabilities: {http, sse}`), `authMethods`, and `_meta` (`agentVersion: "2.0.21"`, `cancelRewind: true`, `mcpServers: []`, `modelState`).
  2. `session/new` (`{"cwd": "<workspace>", "mcpServers": [...]}`) returns `sessionId`, `modes` (`default`, `plan`, `ask`), `models` (`currentModelId`, `availableModels`), `configOptions` (`model`, `reasoning_effort` with `category: "thought_level"` and values `low`/`medium`/`high`/`xhigh`, `fast`), and `_meta`.
  3. Session configuration: `session/set_mode` (`default` / `plan` / `ask`), `session/set_model` (`{sessionId, modelId}`), and `session/set_config_option` (`{sessionId, configId: "reasoning_effort", value}`).
- **Turns, streaming, interrupts, and teardown**:
  - `session/prompt` streams `session/update` notifications (`agent_message_chunk`, `agent_thought_chunk`, `tool_call`, `tool_call_update`, `available_commands_update`) and returns `{stopReason, _meta: {modelId, usage: {inputTokens, outputTokens, totalTokens, cachedReadTokens, reasoningTokens}}}`.
  - Provider-specific notifications (`_x.ai/*`) are safely ignored by the tolerant reader.
  - **Denial vs explicit interrupt**: `grok 2.0.21` returns `stopReason: "cancelled"` both on explicit `session/cancel` (`_meta.cancellationCategory: "MidTurnAbort"`) and when a `session/request_permission` prompt is answered with `reject-once` (no `cancellationCategory`). `driver-grok-acp` tracks explicit host turn cancellation (`cancelling`) per turn so explicit interrupts emit `TurnTerminalStatus::Interrupted` while denial-ended turns emit `TurnTerminalStatus::Completed` per spec §11.2 #5.
  - **MCP tool calls**: `session/request_permission` carries `toolCall.rawInput: {"variant": "MCPTool", "tool_name": "<server>__<tool>", "tool_input": {...}}` and completed `tool_call_update` carries `rawOutput: {"type": "MCP", "server_name": "<server>", "tool_name": "<tool>"}`. Because `session/new` connects MCP servers asynchronously and succeeds even on nonexistent binaries, `supports_caller_mcp_attach_verification()` remains `false`. Rather than relying on implicit parent `AQUARIUM_CONTEXT` inheritance into spawned stdio MCP servers (unobserved separately in §6), `driver-grok-acp` propagates session `AQUARIUM_CONTEXT` into each `mcpServers[i].env` entry when not explicitly overridden.
  - **Tool metadata carry-over**: `grok 2.0.21` omits `kind` and `title` on terminal `tool_call_update(status: "completed")` frames; `driver-grok-acp` retains `(kind, tool_name)` per `toolCallId` within the active turn so `paths_read` and `paths_written` remain populated on completed `ToolActivity` events.
  - **Resume and close**: `session/resume` (`{sessionId, cwd, mcpServers}`) resumes persisted sessions across fresh processes. `session/close` (`{sessionId}`) returns `{_meta: {"x.ai/closeOutcome": "closed"}}` (typically ~0.6–0.9 s; `CLOSE_RPC_TIMEOUT = 3s`). Because SIGKILL after `CLOSE_GRACE = 500ms` can leave Grok's local `quitting_grok` session lease active for up to ~30 s (`-32600` with `data.code = "held_by_other_process"`), `driver-grok-acp` retries `session/resume` up to 5 times with 500 ms backoff when `held_by_other_process` is returned, while `SupervisedProcess` enforces PGID teardown and `ExitProof` on `close()`.
  - **Constraints**: Live `TASK-144` / `TASK-147` probes showed that top-level `--tools`, `--sandbox`, `--disable-web-search`, `--no-subagents`, `--no-memory`, and `GROK_HOME` do not remove built-in tools, user hooks, or ambient user MCP servers inside `grok agent --no-leader stdio`. `driver-grok-acp` therefore fails closed (`DriverError::Unsupported`) when `required: true` is requested for those constraints and reports `unverified` when `required: false`. `QUALIFIED_VERSIONS` registers `&["2.0.21"]` (`TASK-147` / `EPIC-038`).

## 3b. `driver-zcode-app` — ZCode App-Server (`zcode 0.18.4`, `ADR-005`)

> `TASK-148` characterized the app-server directly, `TASK-149` and `TASK-150` implemented the driver against an offline fake (§5.5), and `TASK-151` verified it live and qualified `0.18.4` with the five tests of `tests/live_zcode_constraints.rs`. Facts marked "static" were read from `zcode.cjs` and not exercised.

- **Invocation**: `ELECTRON_RUN_AS_NODE=1 <bundle>/Contents/MacOS/ZCode <bundle>/Contents/Resources/glm/zcode.cjs app-server --stdio`, with child `current_dir(&spec.workspace)`. The bundle defaults to `/Applications/ZCode.app`. Override precedence, `probe()`, binary identity, and the version token (`0.18.4`) are in `ADR-005` Decision 3. `runtime/capabilities` carries no version field, so the version always comes from `--version`.
  - `probe()` runs `--version` from the bundle, so it checks the bundle's signature first. The probe never fails: every problem, also a failed check, is reported as the reason why the driver is unavailable. The daemon probes before it creates or resumes a session, so there a failed check is `DRIVER_UNAVAILABLE`. With `DOLGORAE_ZCODE_BIN` set, the probe runs only that trusted program and needs no check. The start of a session still checks the bundle, because its signed program decrypts the key, and then a failed check is an `auth` error.
  - The program that `DOLGORAE_ZCODE_BIN` names is located once and made absolute, and the same path is hashed, probed, and launched. Otherwise a relative `PATH` entry could name another program in the workspace, where the session runs.
- **Framing**: NDJSON without a `"jsonrpc"` field, which `parse_jsonrpc_line` already accepts. Request schemas are strict: an unknown field fails with `-32602` (`unrecognized_keys`). Errors may carry `data.stack` with local paths; never forward `error.data`. `startup/storageState` notifications can arrive before the first response.
- **Private files and environment**: bind `ZCODE_BUILTIN_PROVIDER_CONFIG_FILE` (copy of the bundled catalog) and `ZCODE_PERSONAL_PROVIDER_CONFIG_FILE`, whose empty form is:

  ```json
  {"schemaVersion":1,"config":{"providerConfigRules":{"providerRules":[]},"modelConfigRules":{"providerModelRules":[],"manualProviderModelRules":[]}}}
  ```

  `ADR-005` Decision 8 lists the variables to strip. The Coding Plan models of `0.18.4` (catalog revision 53) are `GLM-5.4`, `GLM-5.3`, and `GLM-5.3-Flash`, the plan's `builtinModelIds`. The catalog also has model rules for `GLM-5.2` and `GLM-5-Turbo`, but ZCode builds the model list only from `builtinModelIds` and the user's own additions, which the driver does not pass on, so a session cannot use those two (static; live, ZCode did not offer `GLM-5-Turbo`).
- **Credential container**: `credentials.json` is one flat JSON object that maps each entry name to a string. The wanted value is the string at the single top-level key `account-provider:coding-plan:account:zai-individual-coding-plan:account:<URL-encoded account>:api-key`.
- **Credential format (`enc:v2:os:`)**: `enc:v2:os:<24 hex fingerprint>:<iv>.<tag>.<ciphertext>`, base64url, AES-256-GCM, 12-byte IV, 16-byte tag, no additional data. The 32-byte key is stored base64url-encoded in the Keychain item with service `ZCode Credential Encryption` and account `sha256hex(<resolved credentials.json path>)`. The fingerprint is the first 24 hex digits of `sha256(key)`. The helper reads the item through `<bundle>/Contents/Resources/app.asar.unpacked/node_modules/@napi-rs/keyring-darwin-arm64/keyring.darwin-arm64.node`. Entry names URL-encode the account part.
- **Handshake**:
  1. `provider/updateAccountConfig`, before any session call. `access` accepts only `type` and `entitled`:

     ```json
     {"revision":"<any string>",
      "basedOnZCodeBuiltinRevision":"zcode-builtin:<catalog revision>:<sha256hex of the exact ZCODE_BUILTIN_PROVIDER_CONFIG_FILE string>",
      "providers":{"account:zai-individual-coding-plan":{"access":{"type":"zhipu-account","entitled":true}}},
      "states":{"account:zai-individual-coding-plan":{"availability":"available","entitled":true,"current":true}}}
     ```

     The reply is `{status: "received", providerCount, receivedRevision}` even when the revision is wrong or `entitled` is `false`; the failure then appears at `session/create` as `-32603` (model not in the registry).
  2. `session/create` with `workspace: {workspacePath, workspaceKey}` (Desktop uses the trimmed `workspaceIdentity` as the key when there is one, otherwise `workspacePath`; the driver sends the canonical workspace path for both), `mode: "build"`, `model: {providerId, modelId, options: {reasoningLevel}}`, `thoughtLevel` (the same level again), `persistence: "immediate"`, `titleGenerationEnabled: false`, `mcpServers`, and the optional tool and directory lists. The session ID is `result.session.sessionId`; `projection.sessionId` is `"unknown"` at this point. Creation takes 0.5 to 0.9 s.
  3. `session/subscribe` with `{sessionId, deliveryKind: "desktop-continuous"}`.
- **Other request parameters** (strict; optional fields marked `?`):

  | Method | Parameters |
  | --- | --- |
  | `session/send` | `{sessionId, content, attachments?, inputId?}`; `content` is a plain string. `inputId` is any non-empty label that the start and end of the turn repeat; the driver sends its own turn ID. Returns `{accepted: true, stateRevision}`, without a turn ID |
  | `session/setModel` | `{sessionId, model: {providerId, modelId, options: {reasoningLevel}}, expectedRevision?, persistAsWorkspaceLastUsed?}` |
  | `session/setThoughtLevel` | `{sessionId, thoughtLevel, expectedRevision?, persistAsWorkspaceLastUsed?}` |
  | `session/setMode` (static) | `{sessionId, mode, expectedRevision?}`; `mode` is `plan`, `build`, `edit`, `yolo`, `guarded`, or `auto`. There is no `persistAsWorkspaceLastUsed` |
  | `session/stop`, `session/close` | `{sessionId}` |

  `persistAsWorkspaceLastUsed` defaults to `true`; always send `false`, so that Dolgorae does not change the user's last-used model.
- **Session snapshot** (live for `session/create` and `session/resume`, otherwise static): `session/create`, `session/resume`, `session/setModel`, `session/setThoughtLevel`, and `session/setMode` all return the same object. The driver reads these fields and nothing else:

  | Field | Meaning |
  | --- | --- |
  | `session.sessionId`, `session.workspace.workspacePath` | identity |
  | `settings.mode.current` | permission mode |
  | `settings.model.current` | `{providerId, modelId, options?}`; a resumed session can name another provider when it was last used in Desktop, so the driver then selects a Coding Plan model |
  | `settings.model.available[]` | `{ref: {providerId, modelId}, label, reasoning?: {levels: [{value, label}], defaultLevel?}, …}`; only entries of the Coding Plan provider are reported |
  | `settings.thoughtLevel` | `{enabled, current?, defaultLevel?, available: [{value, label}]}` for the current model |

  The default model is the first entry of `config.builtinModelIds` in the Coding Plan rule of the bundled catalog (`GLM-5.4` in revision 53).
- **Events**: every observed `session/event` had the same envelope. Only events inside a turn were captured, so treat `turnId` as optional:

  ```json
  {"method":"session/event","params":{"type":"<event>","payload":{},"sessionId":"…","turnId":"…","eventId":"…","seq":1,"timestamp":0,"traceId":"…","deliveryKind":"desktop-continuous"}}
  ```

  | `params.type` | `params.payload` | Use |
  | --- | --- | --- |
  | `turn.started` | `{turnNumber, input, messageId, queryId, inputId?, …}` | turn begins |
  | `model.streaming` | `{kind, delta, done, assistantMessageId}` plus, for tool kinds, `toolCallId` and `toolName`. `kind` is `text_delta`, `reasoning_delta`, `tool_input_start`, `tool_input_delta`, `tool_input_end`, or `tool_call` | `text_delta` is assistant text. `tool_call` also has the complete `input` object and is the source for `ToolActivity` input |
  | `tool.updated` | `kind: "scheduled"` `{toolCallId, toolName, …}`, without the input; `"started"` `{toolCallId, toolName, startedAt}`; `"result"` `{toolCallId, duration, result: {success, content, display?, truncated, perf, …}}`; `"error"` `{toolCallId, error: {type, code, message, detail, stack}}`; `"batch"` `{toolCallIds, successCount, errorCount}` | tool lifecycle. `result.content` is a string; MCP results have `result.display: {kind: "mcp_tool", serverName, toolName}`. A denied tool gets no `result` or `error` of its own, so the driver ends it itself. Static: the `content` of a `WebSearch` result is text with a `Links:` list, one `- [title](url)` line for each source, or `- No links found.`; the driver reads the addresses from these lines |
  | `permission.requested` | `{requestId, toolCallId, toolName, riskLevel, reason, input, suggestedPermissionUpdates, options}` | informational; act on the reverse request |
  | `permission.resolved` | `{requestId, toolCallId, decision, reason}` | informational |
  | `session.updated` | one form is `{messageCount, providerId, modelId, toolCount, iteration}`; other forms carry request metadata. `type: "model_request_failed"` has `reason`, `statusCode`, `retryable`, and also `requestHeaders` and `responseHeaders` (static) | secondary tool-count check (see "Tool surface"). The driver reads `reason` and `retryable` of `model_request_failed` to report a repeated request. Never forward the payload: its headers can contain the plan key |
  | `turn.completed` | `{response, resultType, usage: {inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens, reasoningTokens, webSearchRequests, …}, inputId?, …}` | `success` maps to completed, `cancelled` to interrupted. Static: `error_max_turns`, `error_max_budget`, `error_during_execution`, and `error_max_tool_calls` also exist and map to failed |
  | `turn.failed` | `{turnPhase, inputId?, error: {type, code, message, detail, underlyingErrorMessage, stack, attribution: {source, reason, statusCode, retryable, …}}}` | classify by `attribution.reason` (row 10); never forward `detail` or `stack` |

  Ignore `state.updated`, `session.titleUpdated`, `streamRecovery.updated`, `v4/*`, `process/*`, `computer-use/*`, and unknown types.
- **Which messages belong to a turn**: a late or foreign message must never prove, change, or end a newer turn, and must never get an approval.
  - Static: `turn.started` is not always the first event of a turn. Preparation and hooks can write events before it, and a turn that fails or is cancelled while ZCode prepares it ends with `turn.failed` or `turn.completed` without ever starting.
  - `turn.started` repeats the `inputId` of `session/send` (live, also after a resume); `turn.completed` and `turn.failed` do so too (static). Static: ZCode also starts turns by itself, for example after a background command; these have a `backgroundSource` and no `inputId` of ours.
  - The driver therefore connects a ZCode turn to its own turn only through `inputId` in one of these three events. After that, an event belongs to the turn when it has our `sessionId` and that `turnId`. Every other event is ignored, also as a proof that ZCode took the turn.
  - A permission, question, form, or plan request needs our `sessionId` and the `turnId` of the running turn. A subagent has its own turn ID, so with `origin.kind: "subagent"` a running turn is enough. The driver refuses every other request without showing it. **Limit**: a subagent that outlives its turn cannot be told apart from one of the next turn, because a nested subagent does not name our turn.
- **Reverse-request parameters**:
  - `interaction/requestPermission`: `{requestId, sessionId, turnId?, toolCallId, toolName, riskLevel, reason, input, origin?, options: [{optionId, kind, name, response}]}`. `riskLevel` is `low`, `medium`, `high`, or `critical`. `origin` is present for subagents: `{kind: "subagent", agentId, agentType, childSessionId, parentSessionId, …}`.
  - `interaction/requestUserInput` for `AskUserQuestion`: `{requestId, sessionId, turnId, toolCallId, toolName: "AskUserQuestion", prompt, input, schema: {toolName}, questions: [{question, header, multiSelect?, options: [{value, label, description?}]}]}`. Answer with the option's `value` (live for one question with one answer). Static: `AskUserQuestion` options have the same `value` and `label`, question texts are unique, blank answers are rejected, and a list is joined with `", "`. The driver therefore sends several selected values as one text joined with `", "`; this is `unobserved` live.
  - The same method for `ExitPlanMode` (static): `schema.interaction: "plan_approval"` with one question whose `Approve` option has the value `approve`. Any other text is feedback that declines the plan. The driver shows it as a question.
  - The same method for MCP elicitation: `toolName: "McpElicitation"`, `input: {serverName, message, requestedSchema}`, `schema: {interaction: "mcp_elicitation", serverName, requestedSchema}`, and one `questions` entry per form field with the single option value `__zcode_free_text__`. Static: the question's `header` is the property's `title`, or its name; boolean and enum fields list their values as options. The driver uses the header to match a form value to its question text. A value for a field that it cannot match fails with `InvalidConfig`, and the request stays open. Only a schema without properties is a plain confirmation.
  - `interaction/requestProviderRuntimeHeaders` (static): `{requestId, sessionId, turnId?, workspace, modelSelection, providerId, accountAccess?: {type, accountType, mode, entitled}, expectedAccountScope?, rejectedProjectTokenFingerprint?, reason}`.
  - **Repeated requests** (static): ZCode sends an unanswered permission, question, form, or plan request again after 1 s and then at doubled intervals up to 10 s. Each copy has a new JSON-RPC `id` and the same `params.requestId`, and one reply to any copy settles all of them. The driver shows and answers each `requestId` once in a session.
- **Reverse requests** (answer each independently, also while a turn runs):

  | Method | Reply |
  | --- | --- |
  | `interaction/requestProviderRuntimeHeaders` (before every model request, 180 s timeout) | `{headersApplied: true, requestAuth: {apiKey}}`, or `{headersApplied: false, errorMessage}`; match `providerId` and `accountAccess.mode` first |
  | `session/requestRuntimePreferences` (15 s timeout) | `{nativeSearchEnhancementsEnabled: false, toolSearchMode: "off", memoryEnabled: false, askUserQuestionAutoResolutionEnabled: false, agentAlwaysBackgroundEnabled: false}` |
  | `session/readReplyLanguage` | `{language: null}` |
  | `interaction/requestPermission` | `{decision: "allow"}` or `{decision: "deny", reason}`; the model reads `reason` as the tool output, so send a full sentence. Never send `permissionUpdates` |
  | `interaction/requestUserInput` | `{action: "accept", content: {answers: {"<question text>": "<value>"}}}`, or `decline` / `cancel`. This shape also works for MCP elicitation, while flat `{<property>: value}` content arrives empty |
  | any other (`requestOfficialMcpAuthHeaders`, `requestCredentialCipher`, `browserList`, `browserExecute`, `subagents/readRuntimeConfig`, unknown) | error `-32601` |

- **Tool input fields**: the `input` object of a permission request and of a `tool_call` event follows the tool's own schema (static; `Edit` and the `WebSearch` query were also seen live):

  | Tool | `input` fields (strings unless noted) |
  | --- | --- |
  | `Bash` | `command` (one shell line, not an argument list), `description?`, `timeout?` (number, ms), `run_in_background?` (boolean), `dangerouslyDisableSandbox?` (boolean) |
  | `Read` | `file_path` (absolute), `offset?` and `limit?` (integers) |
  | `Write` | `file_path` (absolute), `content` |
  | `Edit` | `file_path` (absolute), `old_string`, `new_string`, `replace_all?` (boolean) |
  | `Glob`, `Grep` | `pattern`, `path?`; `Grep` also has `glob?` and more options |
  | `WebFetch` | `url`, `prompt` |
  | `WebSearch` | `query`, `allowed_domains?` and `blocked_domains?` (string lists) |

- **Interaction mapping**: `toolName` `Bash` is `CommandApproval`, `Write` and `Edit` are `FileChangeApproval` (path in `input.file_path`), `mcp__<server>__<tool>` is an MCP tool approval, `AskUserQuestion` is `UserQuestion` (`blocked/question`), and a request with `schema.interaction: "mcp_elicitation"` is `McpElicitation` with server name, message, and schema (`blocked/permission`, specs §11). Form and URL elicitations are never covered by the silent MCP `allow` rule (specs §13.6). Requests from a subagent reach the same session with `origin.kind: "subagent"` (observed for `Bash`; a subagent's `Write` and `Edit` prompts are `unobserved`).
- **MCP tool names** (static): ZCode builds `mcp__<server>__<tool>` after it changes both parts: every character outside `[a-zA-Z0-9_-]` becomes `_`, and then each run of `_` becomes one `_`. A part therefore never contains `__`, but it can start or end with `_`.
  - The driver refuses a caller's server name with `InvalidConfig` before anything starts, unless it matches `[A-Za-z0-9_-]+`, has no `__`, and neither starts nor ends with `_`. ZCode leaves such a name unchanged, so it matches its own `allow` rule.
  - `mcp__a___x` can be tool `_x` of server `a` or tool `x` of server `a_`. When the tool part starts with `_`, the silent `allow` rule does not apply and the normal approval policy decides.
  - Two servers whose names ZCode changes to the same text, such as `my.srv` and `my_srv`, cannot be told apart. An `allow` rule for a caller's `my_srv` therefore also covers a server `my.srv` from the user's own configuration.
- **Permission mode** (static): `session/resume` has no `mode` parameter and restores the stored one, so a session that was continued in ZCode Desktop can come back in `yolo` or `guarded`, which run tools without asking the host, or in `edit`, which does so for workspace file edits.
  - The driver checks `settings.mode.current` before anything else. After a resume in another mode, or with no mode, it sends `session/setMode` with `build`. The resume fails unless the answer names `build`, and `session/create` fails in the same way.
  - `session/setMode` also saves the mode as ZCode's default for that project in the user's ZCode database, and no parameter prevents this. The reset can therefore change a project default of `yolo` to `build`. ZCode reads that default only for a session that is created without a mode or resumed without a stored one.
  - Plan mode is a separate flag. `EnterPlanMode` and an approved `ExitPlanMode` change only the flag, so `settings.mode.current` stays `build` and the session returns to `build`. `session/setMode` with `build` also clears the flag.
  - A subagent inherits the mode, except when its profile is a user-level file in ZCode's own `agents` directory: `permissionMode: bypassPermissions` or `dontAsk` runs that subagent in `yolo`, and `acceptEdits` runs it in `edit`. The `Agent` tool itself asks for no approval. ZCode ignores the field in project profiles, and a plugin profile can only make the mode stricter.
- **Plan key in provider text**: ZCode can repeat the key in error text. Every event passes one place before it leaves the driver, which removes the key from all of its string values, and errors of driver calls are treated in the same way.
  - After the provider rejected a key, the driver no longer has it and cannot find it in text. From then on, the text of `turn.failed`, of failed tools, and of JSON-RPC errors is replaced by a fixed sentence for the rest of the session. The classification stays, and a code or reason stays when it has only ASCII letters, `_`, and `-`; otherwise it becomes `unknown`. The events of the failed turn itself are cleaned before the key is dropped.
  - **Limit**: a key that is split over several `text_delta` events is not found. This is acceptable, because ZCode puts the key only into request headers and the model never receives it.
- **Dropped `send_turn()`**: the caller can go away while ZCode decides about a turn. The driver still writes the whole request and keeps the turn slot until ZCode reports the outcome.
  - Until then it sends `session/stop`, refuses requests, emits no events of that turn, and answers a new turn with the usual "busy" error. A turn whose `TurnStarted` was already emitted just continues.
  - The role instructions are sent again only when ZCode refused the turn or the request was not written completely.
  - ZCode gets 30 s to answer `session/send` and then 30 s to end the turn. After that its state is unknown, so the driver ends the process. The session closes with that reason and can be resumed. The same happens when `session/send` gets no answer although its caller still waits.
  - Static: ZCode can end a turn that is cancelled during its preparation without any turn event. For a dropped turn, this case also ends with the 30 s limit. When the user interrupts a turn that was already reported as started, ZCode confirms the stop, and no event connects the turn within 2 s, the driver reports it as `interrupted` itself and frees the slot.
- **Prompts that ZCode runs as commands** (static): ZCode trims the text of `session/send` and runs `/compact`, `/rewind`, and `/fork` itself. `/rewind` and `/fork` can restore or delete workspace files from a checkpoint. They never ask the host, also in a read-only session. The driver therefore refuses a prompt whose first word is `/rewind` or `/fork` with `Unsupported`, before it changes any state or sends anything. Like `trim()` in JavaScript, it skips U+FEFF. Every other text goes through. The driver puts no session schema before `/compact`, because ZCode recognizes the command only at the start of the text. Role instructions that start with one of the two commands are refused when the session starts, because ZCode would read them and the first prompt as one command.
- **Role instructions and output schema**: the protocol has no field for either. The role instructions come before the first prompt after a start or resume. Every turn except `/compact` names at most one schema before its prompt: its own `output_schema_override`, or else the `output_schema` of the session. It is the schema that `dolgorae-core` checks the answer against.
- **Reasoning level**: `session/create` needs the level twice. Without `model.options.reasoningLevel` it fails with `-32603` (`Reasoning level is required for <provider>/<model>`), also when `thoughtLevel` is present (live). With the level only in the model options, the session opens, but `settings.thoughtLevel.current` is missing (live), because ZCode applies only `thoughtLevel` (static). The driver sends the same value in both fields, and ZCode then reports it as the current level (live).
  - ZCode reports the levels of a model only after a session exists. Without a requested `effort`, the driver therefore sends `max`, which is ZCode's own default, the last level, for all three Coding Plan models (static).
  - `session/resume` accepts `thoughtLevel` but never reads it (static), so the driver does not send it there. When a resume requests another level than the stored one and keeps the model, the driver sends `session/setThoughtLevel` afterwards and reports the level that ZCode confirms.
  - A requested level must belong to the model, otherwise the resume fails with `InvalidConfig`. When a resume changes the model, the session keeps its level if the new model has it and otherwise gets that model's `defaultLevel`; without a usable level it fails in the same way, before `session/setModel`. A per-turn level that the model does not have, or that ZCode refuses, does not fail the turn: the session returns to its own level, unless that is the refused one, and reports `effort_applied: false`.
- **Interrupt, resume, teardown**: `session/stop` ends the turn with `resultType: "cancelled"`. The driver sends it before it refuses the open requests of the turn, because after a refusal alone the model would continue. `session/resume` takes `{sessionId, workspace, mcpServers, toolAllowlist, toolDenylist, additionalDirectories}`; tool lists are not remembered, so send them again. It returns the whole stored history in one line, as `session/setThoughtLevel` does (static). The driver therefore reads lines of up to 64 MiB instead of the shared 16 MiB; a longer line is dropped, and the session cannot be reopened. Change the model with `session/setModel`, which needs `options.reasoningLevel`. On close, the driver first stops approving and showing requests, refuses the open ones, and then sends `session/close`; together this may take 3 s, also when ZCode no longer reads its input. `session/close` returns `{closed: true}`; then close stdin and let `SupervisedProcess` kill the process group after the grace period, because exit took between 18 ms and 7.75 s. On macOS, `close` can report `pgid_empty: unknown` although the group is empty a moment later (`DF-V2-010`).
- **Tool surface**: names must match exactly; patterns such as `mcp__echo__*` match nothing and unknown names are accepted silently.
  - **An allowlist also switches off the approval of its tools.** Live, with `Write` in `toolAllowlist`, ZCode wrote a file in the workspace and one in a read root without asking the host, although the session was in `build` mode. With a `toolDenylist` in the same session, it asked for both. Static: ZCode copies `toolAllowlist` into its `permission.allowedTools`, which it checks before the rules of the mode. The driver therefore sends an allowlist only when every named tool runs without a prompt anyway: `Glob`, `Grep`, `Read`, and `WebSearch`.
  - When only those tools remain and there are no MCP servers: use `toolAllowlist`. An empty list leaves no tools at all (`toolCount: 0`, with and without bundled plugins), which is `native_tools: none`. Live, in a private `HOME`, it removed built-in, plugin, and injected MCP tools alike. With the real `HOME`, the user's own MCP servers ran, and the tool-count check did not stop a turn with the allowlist `Glob`, `Grep`, `Read` (live); the count itself was not recorded.
  - When another tool remains, such as `Write`, or with an injected MCP server (the `"dolgorae"` mailbox): use `toolDenylist`. With an MCP server, an allowlist would also hide its tools, and `mcp/list` does not return tool names. This case needs `config_isolation` **and the characterized version `0.18.4`**, because a denylist cannot stop a tool that a later version adds. On any other version, `required: true` fails with `Unsupported` before the session is created, and `required: false` reports `unverified`. The check compares the `--version` result with a constant in the driver, not with `QUALIFIED_VERSIONS`. Disable bundled plugins with `{"plugins":{"enabled":false}}` in the private `HOME` at `.zcode/cli/config.json`, and put the unwanted built-in tools in `toolDenylist`. Live in `TASK-148`, `Edit`, `Glob`, `Grep`, `Read`, `Write`, and the injected server's tool were exactly what remained; the driver now also keeps `WaitForMcpServers`.
  - `WaitForMcpServers` stays available whenever a server is injected. ZCode connects servers in the background, so their tools can be missing at the start of the first turn. Live, the model did not call the injected server in the one run whose denylist named this tool, and it called the server in every run without it.
  - Subagents inherit both lists: under `toolAllowlist: ["Agent", "Read"]` a subagent had only `Read` and its report tool, and under a denylist it had neither `Bash` nor `Write`. Under the denylist it also named an MCP tool (`mcp__web_reader__webReader`) that was never seen in a parent session; the name comes from the model and its source is unknown. So remove `Agent` whenever a constraint relies on a denylist.
  - Built-in tools on `0.18.4`: `Agent`, `AskUserQuestion`, `Bash`, `CronCreate`, `CronDelete`, `CronList`, `CronUpdate`, `Edit`, `EnterPlanMode`, `ExitPlanMode`, `Read`, `ReadTopicResource`, `SendMessage`, `Skill`, `TaskStop`, `TodoRead`, `TodoWrite`, `WaitForMcpServers`, `WebFetch`, `WebSearch`, `Write`. `Glob` and `Grep` appear only when `Bash` is removed, so a denylist must name them too when they are unwanted. Plugins add `mcp__node_repl__js` and `mcp__plugin_*` tools.
  - `session.updated` `toolCount` is a secondary check only. It arrives after the first turn has started and cannot show that one tool replaced another, so it never justifies an enforcement claim. The driver compares it only when it sent a `toolAllowlist`. If ZCode reports more tools than the list names, the driver stops the turn and ends it as failed. With a `toolDenylist` the expected number is unknown, so nothing is compared.
  - A tool list is sent only for `tool_surface`, `network_access: false`, a session without web search, or a read-only session. Without one of the other three, a read-only session gets only the denylist `Edit`, `Write`, which supports no enforcement claim. `write_scope` and `read_roots` never remove tools by themselves, so a required one fails unless another constraint removes `Bash` and `Agent`.
- **Private `HOME`**: with `config_isolation`, only the app-server process gets a `HOME` inside the private directory of the session, with `.zcode/cli/config.json` and nothing else. The login files, the decryption helper, and the version probe keep the user's `HOME`, and a `HOME` in the session's own environment does not replace the private one. Closing the session removes the directory.
- **Launch order**: the driver checks the login selection and the bundle signature, runs `--version`, decides about the constraints, reads the key, and then starts the app-server. A constraint that cannot be met therefore fails before the key is read.
- **MCP attachment**: `mcpServers` entries are `{name, command, args, env: [{name, value}]}`. `session/create` succeeds even for a missing binary. Call `mcp/list {workspace, mcpServers}` with the same declaration to start the servers and read `statuses.<name>` (`status`, `toolCount`, `error`). **It does not report the session's connection**: `mcp/list` started its own server process, and the session's tool call went to a different one. It therefore cannot verify attachment, and it doubles the start-up side effects of a caller's server. Plan `supports_caller_mcp_attach_verification() == false`.
- **State files**: `provider/updateAccountConfig` writes no file. With no `ZCODE_*` state variable set, one session wrote only under `HOME`: `.zcode/cli/db/db.sqlite*` (sessions and saved grants), `.zcode/cli/log/zcode-<date>.jsonl`, `.zcode/cli/rollout/model-io-<session>.jsonl`, `.zcode/cli/node-fallback/v1/`, `.zcode/cli/plugins/` (1,185 seeded files unless plugins are disabled), and `.zcode/v2/telemetry-state.json`. The workspace stayed unchanged. `ZCODE_STORAGE_DIR` moves the rollout, plugin, and fallback files, but not the database or the log.
- **Default session with the real `HOME`** (`TASK-151`): it starts the user's MCP servers and the servers of the bundled plugins. It writes the session database and the log, and adds one `rollout/model-io-<session>.jsonl` per session; the first session also rewrote manifests of the bundled plugins (live). ZCode keeps only the newest three `model-io` files and deletes older ones (static), so two or three sessions of Dolgorae can remove those of earlier sessions from ZCode Desktop. Whether user hooks, agent profiles, and saved grants took effect was not checked; the driver assumes that they do.

## 4. Verified Provider Characterization Matrix

The initial `TASK-105` rounds drove the installed CLIs directly in isolated
temporary workspaces (outside the Dolgorae drivers), `TASK-127` subsequently
verified `codex-cli 0.172.0` end-to-end through `driver-codex-app`, `TASK-114`
verified `agy 1.5.25` end-to-end through `driver-agy-acp`, and `TASK-117` / `EPIC-030`
verified `claude 2.1.337` and `claude 2.1.339` end-to-end through `driver-claude-wire`
and the full `dolgorae serve` / CLI / `dolgorae mcp` stack, and `TASK-144` / `TASK-147`
characterized and verified `grok 2.0.21` end-to-end through `driver-grok-acp` in isolated
temporary workspaces:

- **2026-11-28 authorized live rounds (two rounds, direct CLI)**: `codex-cli 0.172.0`,
  `claude 2.1.332`, and `agy 1.5.19` (covering per-thread/CLI configuration
  isolation, tool surface limits, MCP sandbox and approval behavior, `agy 1.5.19`
  `--gemini-dir` isolation, `session/new` tier, isolated outside-read prompt,
  `accept-edits` edit/delete/outside-write/network-command prompts, denied-turn
  `end_turn` without assistant text, and unremovable `search_web`).
- **2026-11-30 authorized live round (direct CLI)**: `codex-cli 0.172.0` (unobserved rows),
  `claude 2.1.332` (unobserved rows), and `agy 1.5.20` (full re-observation
  because installed `1.5.20` differs from `1.5.19`, confirming every `1.5.19`
  finding on `1.5.20` and probing previously unobserved rows).
- **2026-12-04 authorized live round (`TASK-127`, through `driver-codex-app`)**:
  `codex-cli 0.172.0` opt-in live verification (`DOLGORAE_LIVE_SMOKE=1`) across
  binary identity and qualification parity, `ephemeral: true` and resume
  rejection, `write_scope` (`/tmp` and outside-workspace denial), `network_access`
  denial, `read_scope` (prompt-free outside and `/tmp` reads), `read_roots`,
  `config_isolation` via `config/read`, caller MCP attachment and silent `allow`,
  `functions.exec` V8 isolate inspection, unattended workspace editing with
  native `output_schema`, denied `ToolActivity`, and `webSearch` (`search` and
  direct `openPage`).
- **2026-12-06 authorized live probes (`TASK-114`, direct CLI, `agy 1.5.25`)**:
  isolated direct `agy 1.5.25` CLI probes (outside `driver-agy-acp`) verifying
  `--version` / `initialize.agentInfo.version` (`"1.5.25"`), `--app-data-dir`
  absolute-path rejection, `--gemini-dir <tmp>
  --include-default-customizations=false` exclusion of `~/.gemini/config/`
  (rules, skills, plugins, user MCPs, `<gemini_dir>/config/hooks.json`),
  workspace `.agents/hooks.json` still firing under `--gemini-dir`, and the 2x2
  outside-workspace `read_file` prompt matrix (parent and `invoke_subagent`,
  with vs without `--gemini-dir`) under Keychain auth vs `-32000:
  Authentication required` under file-backed OAuth and `--include-default-customizations=false` alone not excluding
  `~/.gemini/config/`, `--sandbox` `accept-edits` workspace shell writes vs
  `default`-mode workspace shell `EPERM` and empty-`--gemini-dir` network
  `EPERM`, and `session/new` silently accepting a nonexistent MCP command
  without attach status.
- **2026-12-06–2026-12-07 authorized live rounds (`TASK-114`, through `driver-agy-acp`)**:
  `agy 1.5.25` opt-in live verification (`DOLGORAE_LIVE_SMOKE=1`: 6/6 tests —
  `live_agy_acp_smoke` and `live_agy_01`–`live_agy_05`) across `probe`, turn,
  interactive `FileChangeApproval`, `interrupt_turn`, `close`, `resume_session`
  context recall, binary identity and qualification parity (`"1.5.25"`),
  `ReadOnly` enforcement + workspace `.agents/hooks.json` `PreToolUse` allow
  hook denial (`live_agy_02c`), optional `config_isolation` (`--gemini-dir`
  with `-32000 Auth` single unisolated fallback, `live_agy_02b`), `--sandbox`
  (`/tmp` and `$TMPDIR` writes permitted, outside/`read_roots` writes blocked,
  `NET_RC` user-setting-dependent, `live_agy_03b`), `read_roots` under
  `AutoApproveScoped` (`live_agy_03c`), `invoke_subagent` parent-ACP permission
  propagation across `FileChangeApproval`, `CommandApproval`, and outside
  `acp:read` (`live_agy_03d`), unattended workspace editing with strict
  prompt-validated `output_schema` JSON (`live_agy_04`), caller MCP silent
  `allow_once` (`live_agy_05a`), and `search_web` activity (`live_agy_05c`).
- **2026-12-07 authorized live rounds (`TASK-117`, direct CLI probes + through
  `driver-claude-wire`)**: `claude 2.1.337` direct CLI probes and full opt-in
  live verification (`DOLGORAE_LIVE_SMOKE=1`: 6/6 tests — `live_claude_smoke_opt_in`
  and `live_claude_01`–`live_claude_05`) across `probe()`, live `can_use_tool`
  `FileChangeApproval` (`Write` + `updatedInput`), `interrupt_turn()`,
  post-interrupt turn usability, real `ExitProof` (`PgidEmptyStatus::Empty`),
  `resume_session()` context recall, binary identity and qualification parity
  (`"2.1.337 (Claude Code)"`, `qualified_versions: ["2.1.337"]`), poisoned
  billing-env scrubbing (`ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`,
  `CLAUDE_CODE_USE_BEDROCK`), `--no-session-persistence` resume rejection,
  `--restricted` workspace vs outside/`/tmp` read/write confinement,
  `--setting-sources ""` + `--strict-mcp-config` + `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`
  empirical removal of workspace hooks, workspace `apiKeyHelper`, user MCPs,
  user/marketplace plugins, hosted `claude.ai` connectors (`mcp__claude_ai_*`),
  `CLAUDE.md`/`AGENTS.md`, user/workspace/plugin skills, and auto-memory,
  `read_roots` prompt-free `Read` + driver-side `FileChangeApproval` write
  denial (`live_claude_03`), unattended workspace editing with native
  `output_schema` (`live_claude_04`), pre-turn bounded `mcp_status` polling
  past `"pending"` + provider-enforced `--allowedTools mcp__live_echo__*`
  silent allow under `AutoDeny` + nonexistent MCP binary pre-turn
  `Unsupported` failure (`live_claude_05a`/`05b`), and `WebSearch`
  `PermissionRequest` + `query` + deduplicated `urls` with `WebFetch` absent
  (`live_claude_05c`).
- **2026-12-08 authorized live re-verification & full-stack manual E2E
  (`EPIC-030`, `claude 2.1.339`)**: after upgrading local `claude` from
  `2.1.337` to `2.1.339` (`"2.1.339 (Claude Code)"`), updated
  `QUALIFIED_VERSIONS` to `&["2.1.339"]` and re-ran the full `6/6` opt-in
  driver live suite (`DOLGORAE_LIVE_SMOKE=1`: `live_claude_smoke_opt_in` +
  `live_claude_01`–`live_claude_05`, all passing) plus an isolated full-stack
  `dolgorae serve` / CLI / `dolgorae mcp` AI-agent manual E2E covering `0700`
  home enforcement, CLI `driver list`/`doctor` and MCP `dolgorae_capabilities`
  qualification parity (`["2.1.339"]`), fail-closed `write_scope(required)` +
  `tool_surface(full)` (`DRIVER_UNSUPPORTED`), Section 9 conflicting
  `output_schema_override` (`BAD_REQUEST`), unattended constrained workspace
  editing + `read_roots` read/write-denial + native `output_schema` + persisted
  post-turn `effective_settings` in SQLite, terminal closed-session
  `SNAPSHOT_CONFLICT`, interactive CLI `FileChangeApproval` answer + graceful
  daemon SIGTERM restart + SQLite `resume` token recall + ephemeral resume
  `DRIVER_UNSUPPORTED` + `ADR-003 D11` `context_refs` boundary, and
  caller-supplied stdio MCP silent allow under `auto_deny` with env redaction.
- **2026-12-20 authorized live round (`TASK-148`, direct app-server, `zcode 0.18.4`)**:
  all 20 rows of §4.5, with a private `HOME` and private state directories, so no
  user hook, user MCP server, or `~/.zcode` history was used. SHA-256 digests of
  `~/.zcode/v2/{setting.json,credentials.json,provider_config.json}` were equal
  before and after the runs.
- **2026-12-20 authorized live round (`TASK-151`, through `driver-zcode-app`, `zcode 0.18.4`)**:
  five tests with `GLM-5.3-Flash` covered the signature check, the decryption of
  the key, the clean environment, turn matching through `inputId`, interrupt,
  close, resume, tool lists, denied writes, read roots, prompted output schemas,
  the mailbox server with `AQUARIUM_CONTEXT`, and a question. Two of them used the
  real `HOME`. The same three digests were equal before and after every run. The
  round led to three corrections of the driver: the reasoning level at
  `session/create`, no allowlist for tools that need approval, and
  `WaitForMcpServers` with injected servers (§3b).
- **2026-12-20 authorized live round (`TASK-152`, through `driver-zcode-app`, `zcode 0.18.4`)**:
  one run of the same five tests with two additions, both observed: a resume with
  another `effort` reports the new level, and a read-only session without
  constraints wrote no file under `.zcode/workflow-drafts`. Four tests passed. The
  first one passed all its earlier checks and then failed in a new part that
  requested `GLM-5-Turbo`, because ZCode does not offer that model on the plan
  (§3b). That part and the code it tested were removed, and the test then passed
  in a second run. The same three digests were equal before and after each run.

Account-disturbing failure states (forcing real credential expiry, quota
exhaustion, or live rate limiting) were not provoked and are marked
`unobserved`. Where only part of a dimension was tested live, the row is marked
`observed (partial)` and explicitly separates live-observed behavior from
`unobserved` sub-items, CLI `--help` / JSON Schema declarations, and planned
driver behavior.

### 4.0 Cross-Provider Constraint & `unverified` Support Matrix

This section is the maintained side-by-side summary of what each Tier-1 driver
currently enforces, reports as `unverified`, or rejects with
`501 DRIVER_UNSUPPORTED`, derived from the live CLI observations in §4.1–§4.5
and each driver's `AgentDriver` / `DriverSession` implementation. The
`driver-zcode-app` column is implemented under `ADR-005` (`TASK-150`) and
verified live (`TASK-151`). "Isolated" there means a session that requests
`config_isolation`. "Without" a tool means that it was removed by an exact
`toolAllowlist`, or by a `toolDenylist` on version `0.18.4`; a denylist on any
other version does not count, for `write_scope` and `read_roots` too. The driver
uses an allowlist only when nothing but `Glob`, `Grep`, `Read`, and `WebSearch`
remains and no MCP server is injected, because ZCode never asks for a tool that an
allowlist names (§3b). For its `auth_mode`, `provider_reported` means the login
selected in ZCode's own settings plus a matching stored credential, because the
protocol has no auth report.

How to read statuses:

- `provider_reported`: the provider CLI/protocol confirmed the effective value.
- `dolgorae_enforced`: Dolgorae enforced and verified the effective value (or
  the safe empty state such as `read_roots: []`).
- `unverified`: neither the provider nor Dolgorae can guarantee or verify the
  constraint. When requested with `{ required: true }`, Dolgorae fails closed
  with `501 DRIVER_UNSUPPORTED`; when requested with `{ required: false }` or
  omitted, the session proceeds best-effort and records
  `evidence: "unverified"` on `effective_settings`.
- `unsupported`: fails closed (`501 DRIVER_UNSUPPORTED`) regardless of runtime
  observation (for example, `CoreEngine` pre-spawn rejection of caller
  `mcp_servers` when `supports_caller_mcp_attach_verification() == false`, or
  requesting `web_search: { value: false, required: true }` on `agy-acp`).

**Maintenance rule**: update this matrix whenever any driver changes constraint
enforcement, `DriverFeatures`, `supports_caller_mcp_attach_verification()`, or
`QUALIFIED_VERSIONS`.

#### Side-by-Side Capability & Constraint Summary

| Setting / Capability | `driver-codex-app` (`codex-cli 0.172.0`) | `driver-agy-acp` (`agy 1.5.25`) | `driver-claude-wire` (`claude 2.1.339`) | `driver-grok-acp` (`grok 2.0.21`) | `driver-zcode-app` (`zcode 0.18.4`) |
| --- | --- | --- | --- | --- | --- |
| `qualified_versions` | `["0.172.0"]` | `["1.5.25"]` | `["2.1.339"]` | `["2.0.21"]` | `["0.18.4"]` |
| `auth_mode` (pre-creation) | `provider_reported` (`account/read`; rejects `apiKey`; `unknown`/`unverified` on `-32601` or unrecognized type) | `provider_reported` (`session/new` `_meta.antigravity.tier` / auth keys; rejects `usage_billed`; `unknown`/`unverified` if omitted/ambiguous) | `provider_reported` (`claude auth status --json`; rejects `usage_billed` pre-creation + post-creation `system/init` kill-switch with core snapshot persistence; `unknown`/`unverified` if unavailable/unrecognized) | `provider_reported` (`grok whoami --format json` + `grok about --json`; scrubs `XAI_API_KEY` + `CURSOR_API_KEY`; rejects `usage_billed`; `-32000` -> `Auth`; `unknown`/`unverified` if unavailable) | `provider_reported` (ZCode's selected plan and plan credential; every other login is rejected with `Auth`; an invalid key appears only on the first turn, and real expiry is `unobserved`) |
| `write_scope` (`none`, `workspace_only`) | `provider_reported` (`readOnly`, or `workspaceWrite` with `excludeSlashTmp`, `excludeTmpdirEnvVar`, and `writableRoots` inside `cwd`) | `unverified` (`--sandbox` allows `/tmp` & `$TMPDIR` shell writes; native `write_file` runs outside terminal sandbox; ACP omits sandbox report) | `dolgorae_enforced` (`--restricted` confines file tools to workspace and refuses `/tmp` & outside writes + `--disallowedTools` for `none`; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (top-level `--sandbox` does not enforce confinement inside `agent stdio`; under `ReadOnly`, selects the first advertised mode in order `read-only`, `read_only`, `ask`, `plan`, `default` (`ask` on live `2.0.21`) + driver hard-deny on `FileChangeApproval`) | `dolgorae_enforced` when isolated and without `Bash` and `Agent` (`none` also removes `Write` and `Edit`; `workspace_only` denies `Write` and `Edit` prompts outside the workspace by canonical path); otherwise `unverified` |
| `read_scope` (`workspace_only`) | `unverified` (outside-workspace and `/tmp` reads follow OS permissions) | `unverified` (unisolated `~/.gemini` allowed prompt-free outside reads; `--gemini-dir` restores `acp:read` prompts, but no enforceable contract) | `dolgorae_enforced` (`--restricted` confines file reads to workspace + `--add-dir` and refuses outside reads; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (no enforceable read-scope boundary under `agent stdio`) | `unverified` (outside reads never prompt) |
| `read_roots` (non-empty list) | `unverified` (`features.read_roots = false`; `[]` is `dolgorae_enforced([])`) | `unverified` (`features.read_roots = false`; `[]` is `dolgorae_enforced([])`; best-effort `--add-dir` + driver write deny under `required: false`) | `dolgorae_enforced` (`features.read_roots = true`; `--restricted` + `--add-dir` for prompt-free reads + driver-side `FileChangeApproval` hard-deny across all policies; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (`features.read_roots = false`; `[]` is `dolgorae_enforced([])`; driver hard-denies `FileChangeApproval` writes targeting `read_roots`) | `dolgorae_enforced` when isolated and without `Bash` and `Agent` (`additionalDirectories` + hard-deny of `Write` and `Edit` prompts; `[]` is `dolgorae_enforced([])`); otherwise `unverified` |
| `network_access` (`false` / `true`) | `provider_reported` (`sandbox.networkAccess`; `unverified` if omitted) | `unverified` (no network flag/ACP report; `--sandbox` network blocking depends on `--gemini-dir` vs host `~/.gemini` settings) | `dolgorae_enforced` (`--restricted` + shell/`WebFetch`/`Agent` removed when `false`; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (no enforceable network-disable control in `agent stdio`) | `dolgorae_enforced` for `false` with an exact `toolAllowlist` (only prompt-free tools remain), or with a `toolDenylist` when isolated on version `0.18.4`; removes `Bash`, `WebFetch`, `Agent`, and plugin tools, and `WebSearch` unless `web_search: true`; otherwise `unverified` |
| `non_persistent_history` (`true`) | `provider_reported` (`features = true`; `thread.ephemeral`; sub-agents fail on ephemeral threads) | `unverified` (`features = false`; no ephemeral mode on `agy 1.5.25`) | `dolgorae_enforced` (`features = true`; `--no-session-persistence`; sets `session_capabilities.resume = false`; `--resume` fails with `No conversation found`) | `unverified` (`features = false`; no ephemeral mode on `grok 2.0.21`) | `unverified` (`features = false`; no such mode) |
| `tool_surface` | `dolgorae_enforced` (`enforcer: provider`; `unverified` if ambient MCP discovery fails or `none` conflicts with non-RO `write_scope`) | `unverified` (`enforcer: dolgorae`; no native tool removal; `read`, `search_web`, `invoke_subagent` start unprompted) | `dolgorae_enforced` (`enforcer: provider`; `--restricted` + exact `--tools` list including `--tools ""` for `none`; `unverified` on sandbox fault) | `unverified` (`enforcer: dolgorae`; top-level `--tools` does not remove built-in tools inside `agent stdio`) | `dolgorae_enforced` (`enforcer: provider`; exact `toolAllowlist` when only prompt-free tools remain, empty for `none`; or, with `Write`, `Edit`, or the mailbox server, an isolated `toolDenylist` without `Agent` on version `0.18.4`); any other denylist is `unverified` |
| `config_isolation` Group 1 (hooks, plugins, user MCPs; gates `required: true`) | `dolgorae_enforced` (`isolated: true` when ambient MCP discovery succeeds; `unverified` if discovery fails/truncates) | `unverified` (workspace `.agents/hooks.json` still runs; file OAuth fails `-32000 Auth` under `--gemini-dir`; `DF-V2-008`) | `dolgorae_enforced` (`isolated: true`; `--setting-sources ""` + `--strict-mcp-config` removes hooks, user MCPs, user/marketplace plugins, and hosted `claude.ai` connectors leaving only `@builtin`; cross-checked on `system/init`) | `unverified` (`GROK_HOME` does not suppress user hooks or ambient user MCPs in `grok 2.0.21`) | `dolgorae_enforced` (private `HOME` + `plugins.enabled: false`; costs resume) |
| `config_isolation` Group 2 (instructions, memory, skills) | `isolated: false` (`memory_removed: true`, `instructions_removed: false`, `skills_removed: false`; `provider_reported` when observed, else `unverified`) | `unverified` (`isolated: false`; `--gemini-dir` excludes `~/.gemini/config/` under Keychain, falls back unisolated on optional `-32000 Auth`) | `unverified` (`isolated: true`, `instructions_removed: true`, `memory_removed: true`, `skills_removed: true`; actively disabled via `--setting-sources ""` + `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`, but `claude 2.1.339` omits protocol-level instruction/memory confirmation) | `unverified` (`isolated: false`; no isolation confirmation in `agent stdio`) | `unverified` (private `HOME` drops user-level files; workspace instructions not characterized) |
| `web_search` & `web_tool_mode` | `provider_reported` (`true`/`false`; `search_and_fetch`) | `provider_reported(true)` only (`search_only`); `web_search: false` is `unsupported` under `required: true` (`unverified` mismatch under `required: false`) | `dolgorae_enforced` (`true`/`false`, `web_tool_mode: search_only`; `WebFetch` removed under `--restricted`; 3-way decoupled; degrades only `web_search` to `unverified` if provider forces `WebSearch` under `optional(false)`) | `unverified` (`web_tool_mode: unknown`; top-level `--disable-web-search` not verified in `agent stdio`; fails closed on `required: true`) | `dolgorae_enforced` (`true`, or `false` by removing `WebSearch` under the tool-list conditions of `tool_surface`, otherwise `unverified`; `search_only`; `ToolActivity` query from the `tool_call` input, URLs extracted from the result text; with `WebFetch` as a separate tool that asks for approval, except for ZCode's built-in list of documentation sites) |
| Caller `mcp_servers` attach verification | `provider_reported` (`mcpServerStatus/list` + `tool_count`; `mcp_allow_enforcer: dolgorae`) | `unsupported` (`supports_caller_mcp_attach_verification() == false`; `CoreEngine` fails closed pre-spawn with `501`; silent `allow_once` verified directly) | `provider_reported` (`supports_caller_mcp_attach_verification() == true`; bounded pre-turn `mcp_status` polling past `"pending"` + `tool_count`; provider-enforced `--allowedTools mcp__<server>__*`, `mcp_allow_enforcer: provider`) | `unsupported` (`supports_caller_mcp_attach_verification() == false`; `session/new` connects MCPs asynchronously and accepts nonexistent binaries; silent `allow_once` matches `MCPTool` `<server>__<tool>`) | `unsupported` (`supports_caller_mcp_attach_verification() == false`; `mcp/list` reports its own connection, not the session's; `CoreEngine` fails closed pre-spawn with `501`) |
| `output_schema` | `native_per_turn` (`native_enforcement: true`, `provider_reported`) | `prompt_validated` (`native_enforcement: false`, `dolgorae_enforced`) | `native_session_only` (`--json-schema` at launch: `provider_reported`, `native_enforcement: true`; conflicting per-turn override fails `400`; unbound per-turn override uses prompt guidance + Core validation: `dolgorae_enforced`, `native_enforcement: false`) | `prompt_validated` (`native_enforcement: false`, `dolgorae_enforced`) | `prompt_validated` (`native_enforcement: false`, `dolgorae_enforced`) |
| `model_scope` / `effort_scope` | `per_turn` / `per_turn` | `session` / `session` (turn-level overrides restore session baseline) | `session` / `session` (per-turn `effort` reports `effort_applied: false` without failing) | `session` / `session` (`session/set_model`, `session/set_config_option("reasoning_effort")`) | `session` / `session` (`session/setModel`, `session/setThoughtLevel`) |
| `resume` / `workspace_file_deletion` | `true` (non-ephemeral) / `true` | `true` / `false` (no native file-delete tool) | `true` (non-ephemeral) / `false` (no native file-delete tool) | `true` / `false` | `true`, but `false` for isolated sessions / `false` (no native file-delete tool) |

#### Consolidated `unverified` & Unsupported Function List by Provider

**`driver-codex-app` (`codex-cli 0.172.0`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `read_scope` | `unverified` (`required: true` → `501`) | Provider OS sandbox does not restrict outside-workspace or `/tmp` reads. | Reads follow OS permissions. Promote when Codex adds enforceable read-scope containment and reports it on `thread/start`. |
| `read_roots` (non-empty) | `unverified` (`features.read_roots = false`; `required: true` → `501`) | `thread/start` lacks a read-only directory mount parameter (`writable_roots` grants writes). | Proceeds without read-root allowlist enforcement (`[]` is `dolgorae_enforced([])`). Promote when Codex exposes native read-only roots. |
| `config_isolation` Group 2 (`instructions`, `skills`) | `isolated: false` (`provider_reported` when `instructionSources` and `skills/list` succeed; else `unverified`) | Per-thread config removes hooks, plugins, memory, and user MCPs (Group 1 passes `required: true`), while `~/.codex/AGENTS.md` and shared skills stay loaded. | Reports `loaded_instruction_sources` and `remaining_skills` truthfully. Promote when Codex supports per-thread disabling of global instructions and skills without losing auth. |
| Conditional `unverified` fallbacks | `unverified` on missing/failed provider RPC signals | `thread/start` omitting `sandbox`/`ephemeral`, `config/read` or `mcpServerStatus/list` failing/truncating, `tool_surface: none` under non-RO `write_scope` (`apply_patch` conflict), or `account/read` `-32601`/unrecognized `account.type`. | Fails closed under `required: true`; degrades truthfully to `unverified` under `required: false`. |

**`driver-agy-acp` (`agy 1.5.25`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `write_scope` | `unverified` (`required: true` → `501`) | `--sandbox` allows `/tmp` and `$TMPDIR` shell writes (`TMP_WRITE_RC=0`, `TMPDIR_WRITE_RC=0`), native `write_file` runs outside the terminal sandbox, and ACP omits effective sandbox status. | Passes `--sandbox`; under `ReadOnly`, selects `default` mode and hard-denies `FileChangeApproval`. Promote when Agy excludes `/tmp`/`$TMPDIR`, sandboxes native `write_file`, and reports effective sandbox state in ACP. |
| `read_scope` | `unverified` (`required: true` → `501`) | Unisolated `~/.gemini` settings allowed prompt-free outside-workspace `read_file` for parent and `invoke_subagent`; ACP exposes no enforceable read-scope contract. | Passing `--gemini-dir` restores `acp:read` prompts for parent and subagents; workspace and `--add-dir` reads stay prompt-free. Promote when Agy enforces and reports read-scope boundaries natively. |
| `read_roots` (non-empty) | `unverified` (`features.read_roots = false`; `required: true` → `501`) | No native read-only mount flag; non-sandboxed shell or unisolated user permission grants can bypass ACP prompts. | Passes `--add-dir` for prompt-free reads and hard-denies `FileChangeApproval` writes targeting `read_roots` (`[]` is `dolgorae_enforced([])`). Promote when Agy adds native read-only mounts enforced across shell and native tools. |
| `network_access` | `unverified` (`required: true` → `501`) | No dedicated network-disable flag or ACP report; `--sandbox` blocks shell egress in empty `--gemini-dir` (`EPERM`) but follows host `~/.gemini` settings when unisolated (`NET_RC=0`), and subagent network egress is `unobserved`. | Passes `--sandbox` when `network_access: false` is requested. Promote when Agy provides deterministic network blocking independent of user config and reports it in ACP. |
| `non_persistent_history` | `unverified` (`features.non_persistent_history = false`; `required: true` → `501`) | `agy 1.5.25` has no ephemeral/non-persistent session flag or ACP parameter. | Runs normal persistent resumable sessions. Promote when Agy adds a native non-persistent session mode. |
| `config_isolation` (Group 1 & Group 2) | `unverified` (`required: true` → `501`; residual tracked in `DF-V2-008`) | `--gemini-dir <tmp> --include-default-customizations=false` excludes `~/.gemini/config/` under Keychain auth, but workspace `.agents/hooks.json` still runs (`hooks_removed: false`), file-backed OAuth fails `session/new` with `-32000 Auth`, ACP omits removal status, and saved user `"Always Allow"` write grants under `--gemini-dir` remain unverified (`DF-V2-008`). | Under `optional(true)`, attempts `--gemini-dir` first and falls back once unisolated strictly on top-level `-32000 Auth` (reporting Group 1 & 2 all-`false` + `unverified`); never copies/symlinks OAuth token files. Promote when Agy disables workspace hooks, decouples file OAuth from `--gemini-dir`, and reports isolation state in ACP. |
| `tool_surface` | `unverified` (`required: true` → `501`) | No launch flag or RPC removes built-in tools; `read` (workspace/`--add-dir`), `search_web`, and `invoke_subagent` start without prompting. | Denies disallowed prompted tool categories via ACP permission callbacks (`enforcer: dolgorae`). Promote when Agy exposes native per-session tool removal/allowlists. |
| `web_search: false` | `unsupported` under `required: true` (`501`); `unverified` mismatch under `required: false` | Built-in `search_web` cannot be disabled (`web_tool_mode: search_only`). | Under `required: false`, proceeds with `web_search` marked `unverified` (`value: true`) without downgrading `tool_surface` or `network_access`. Promote when Agy adds a flag/RPC to disable `search_web`. |
| Caller `mcp_servers` attach verification | `unsupported` (`supports_caller_mcp_attach_verification() == false`; `CoreEngine` fails closed pre-spawn with `501`) | `session/new` silently accepts nonexistent MCP binaries, returns no attach status, and exposes only flat `mcp_<server>_<tool>` names without structured server identity. | Internal `"dolgorae"` mailbox MCP works; caller-declared MCPs remain blocked at `CoreEngine` until Agy reports structured per-server attach status and identity. |
| Native `output_schema` & `workspace_file_deletion` | `prompt_validated` (`native_enforcement: false`); `workspace_file_deletion: false` | ACP v1 lacks a native `outputSchema` parameter and Agy has no native file-delete tool. | Enforces strict JSON schema via appended system-prompt instructions + core validation (`dolgorae_enforced`). |

**`driver-claude-wire` (`claude 2.1.339`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `config_isolation` Group 2 (`instructions_removed`, `memory_removed`, `skills_removed`) | `isolated: true`, `evidence: "unverified"` (does not gate `required: true`; Group 1 is `dolgorae_enforced`) | `--setting-sources ""` + `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` removes `CLAUDE.md`/`AGENTS.md`, user/workspace/plugin skills, and the auto-memory system prompt section (verified live on `2.1.337` and `2.1.339`), while `claude 2.1.339` omits protocol-level confirmation of instruction and memory suppression on `initialize`/`system/init`. | Actively disables instructions, skills, and auto-memory and reports Group 2 honestly as `unverified`. Promote to `provider_reported` if a future Claude Code release reports instruction/memory sources explicitly on `system/init`. |
| `write_scope`, `read_scope`, `read_roots`, `network_access` when `tool_surface: full` or sandbox fault | `unverified` (`required: true` → `501`) | `--restricted` containment is only guaranteed when shell/unrestricted tools are absent and the provider does not report a sandbox fault (or leak `Bash`/`WebFetch` in `system/init`). | Falls back truthfully to `unverified` when `tool_surface: full` is requested, `initialize` reports `restricted: false`/`sandbox_enforced: false`, or post-turn `system/init` exposes `Bash`/`WebFetch`. |
| `config_isolation` Group 1 runtime downgrade | `dolgorae_enforced` pre-turn; downgrades to `unverified` on `system/init` leak | If a future CLI release leaks non-`@builtin` plugins, `mcp__claude_ai_*` hosted connectors, or undeclared `mcp_servers` in `system/init` despite `--setting-sources ""` + `--strict-mcp-config`, `reconcile_init_settings` downgrades Group 1 truthfully. | Persisted to the durable session snapshot on `TurnCompleted`/`SessionClosed`. |
| `web_search: false` when provider forces `WebSearch` | `unverified` mismatch (`required: true` → `501`) | If a provider version retains `WebSearch` despite `--tools`/`--disallowedTools`, `web_search: optional(false)` 3-way decoupling marks only `web_search` `unverified(true)` without downgrading `tool_surface`, `network_access`, or `config_isolation` (when `web_search` is omitted or `required: false` is not requested, undecoupled `tool_surface` and `network_access: false` also downgrade to `unverified`). | Fails closed under `required: true`; proceeds with honest `unverified` mismatch under `required: false`. |
| `workspace_file_deletion`, per-turn native `output_schema`, & per-turn `effort` | `workspace_file_deletion: false`; `output_schema: native_session_only`; `effort_scope: session` | Claude has no native file-delete tool, binds `--json-schema` at process launch, and applies `--effort` per session. | Conflicting per-turn `output_schema_override` fails `400`; unbound sessions use prompt guidance + Core JSON Schema validation; per-turn `effort` reports `effort_applied: Some(false)` without failing. |

**`driver-grok-acp` (`grok 2.0.21`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `write_scope`, `read_scope`, `network_access`, `tool_surface`, `web_search` | `unverified` (`required: true` → `501`) | Top-level `--sandbox`, `--tools`, `--disable-web-search`, `--no-subagents`, and `--no-memory` do not enforce confinement or remove built-in tools inside `grok agent --no-leader stdio`. | Under `ReadOnly`, selects the first advertised mode in order `read-only`, `read_only`, `ask`, `plan`, `default` (`ask` on live `2.0.21`) and hard-denies `FileChangeApproval`; denies disallowed prompted tool categories via ACP callbacks (`enforcer: dolgorae`). Promote when Grok Build CLI enforces and reports per-session containment in ACP. |
| `read_roots` (non-empty) & `non_persistent_history` | `unverified` (`features = false`; `required: true` → `501`) | `grok 2.0.21` lacks native read-only directory mounts and ephemeral/non-persistent session flags. | Hard-denies `FileChangeApproval` writes targeting `read_roots` (`[]` is `dolgorae_enforced([])`); runs normal persistent resumable sessions. Promote when Grok adds native read-only mounts and ephemeral sessions. |
| `config_isolation` (Group 1 & Group 2) | `unverified` (`required: true` → `501`) | Setting `GROK_HOME` does not suppress `~/.grok` hooks or ambient user MCP servers inside `agent stdio`. | Reports Group 1 and Group 2 `isolated: false` + `unverified`. Promote when Grok supports isolated per-session configuration without leaking user hooks or MCPs. |
| Caller `mcp_servers` attach verification | `unsupported` (`supports_caller_mcp_attach_verification() == false`; `CoreEngine` fails closed pre-spawn with `501`) | `session/new` starts MCP servers asynchronously and accepts nonexistent binaries without reporting attach status. | Internal `"dolgorae"` mailbox MCP works (with `AQUARIUM_CONTEXT` propagated into `mcpServers[].env`); caller-declared MCPs remain blocked at `CoreEngine` until Grok reports synchronous attach status. |
| Native `output_schema` & `workspace_file_deletion` | `prompt_validated` (`native_enforcement: false`); `workspace_file_deletion: false` | ACP v1 lacks a native `outputSchema` parameter and Grok has no dedicated file-delete tool contract. | Prepends role and JSON schema instructions on turn 1 + Core JSON Schema validation (`dolgorae_enforced`). |

**`driver-zcode-app` (`zcode 0.18.4`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `read_scope` | `unverified` (`required: true` → `501`) | No OS sandbox, and reads outside the workspace never prompt. | Reads follow OS permissions. Promote when ZCode prompts for or blocks outside reads. |
| `write_scope` and non-empty `read_roots` without isolation, with `Bash` or `Agent`, or with a denylist on a version other than `0.18.4` | `unverified` (`required: true` → `501`) | A user hook or saved project grant can approve a write without asking the host, an approved shell command can write anywhere, and write prompts from a subagent were not observed. | The driver still denies prompted writes outside the allowed paths. Request `config_isolation` and a tool surface without the shell and subagents to get enforcement. |
| `tool_surface`, `network_access: false`, and `web_search: false` with a denylist, without isolation or on a version other than `0.18.4`; `network_access: false` with `Bash` or `Agent` | `unverified` (`required: true` → `501`) | Shell commands have network access, and a denylist covers neither the user's own MCP servers and plugins nor tools added by a later version. | Request `config_isolation` on `0.18.4`, or a tool surface without writes, shell, and MCP servers, which gets an exact allowlist. Promote the shell case when ZCode provides a network-restricted shell. |
| Caller `mcp_servers` attach verification | `unsupported` (`supports_caller_mcp_attach_verification() == false`; `CoreEngine` fails closed pre-spawn with `501`) | `session/create` accepts missing binaries, and `mcp/list` opens a separate connection, so nothing reports the session's own attachment before a turn. | The internal `"dolgorae"` mailbox MCP works. Promote when ZCode reports per-session attach status. |
| `non_persistent_history` | `unverified` (`features = false`; `required: true` → `501`) | `persistence: "deferred"` becomes persistent at the first turn. | Runs a normal persistent session. Promote when ZCode adds such a mode. |
| `config_isolation` Group 2 | `unverified` (does not gate `required: true`) | The private `HOME` drops user-level instructions and skills, but loading of workspace instruction files was not characterized and the protocol does not report it. | Reported as `unverified`. Promote when ZCode reports loaded instruction sources. |
| Resume of an isolated session | unsupported (`session_capabilities().resume = false`) | The session database lives in the private `HOME`, which is removed at close. | Start a new session. |
| Native `output_schema` & `workspace_file_deletion` | `prompt_validated`; `workspace_file_deletion: false` | `session/send` has no schema field, and ZCode has no file-delete tool. | Prompt instructions in every turn + core validation (`dolgorae_enforced`). |

### 4.1 Codex (`codex-cli 0.172.0`)

| Dimension | Version | Status | Verified behavior |
| --- | --- | --- | --- |
| 1. Launch arguments | `0.172.0` | `observed` | `codex app-server --stdio` accepted (`--stdio` aliases `--listen stdio://`); `-c`, `--enable`, `--disable`, `--strict-config`, and `generate-json-schema` accepted. |
| 2. Session start and resume | `0.172.0` | `observed` | `initialize` + `initialized`, then `thread/start` and `thread/resume`. Non-ephemeral `thread/resume` succeeds; ephemeral `thread/resume` fails with JSON-RPC `-32600` (`no rollout found`). |
| 3. Complete turn frames | `0.172.0` | `observed` | `turn/start` returns `{turn: {id}}`, followed by `thread/status/changed`, `turn/started` (`inProgress`), optional `hook/*` and `mcpServer/startupStatus/updated`, `item/started`/`item/completed` (`userMessage`, tool items, `agentMessage`), `item/agentMessage/delta`, `turn/moderationMetadata`, `thread/tokenUsage/updated`, `account/rateLimits/updated`, `thread/status/changed`, and `turn/completed`. |
| 4. Approval, permission, and question requests | `0.172.0` | `observed (partial)` | Live-observed: `item/commandExecution/requestApproval` (`command` sent as a shell string; `decline` and `cancel` replies tested live), `item/fileChange/requestApproval` outside-workspace prompting (2026-11-28), and MCP per-call approval prompting. Schema-declared and driver-encoded in `crates/drivers/driver-codex-app/src/protocol.rs` (`unobserved` live): `accept` / `acceptForSession` command-approval replies, all four `fileChange` reply strings (`accept` / `acceptForSession` / `decline` / `cancel`), `item/permissions/requestApproval` (driver decline encodes `{"permissions": {}, "scope": "turn"}`), `item/tool/requestUserInput` (driver decline/cancel encodes `{"answers": {}}`), and `mcpServer/elicitation/request` (`accept` / `decline` / `cancel`). Schema-declared only (not driver-encoded and `unobserved` live): `acceptWithExecpolicyAmendment` command-approval reply, `item/tool/call`, `account/chatgptAuthTokens/refresh`, `attestation/generate`, and legacy `applyPatchApproval` / `execCommandApproval`. |
| 5. Interrupt | `0.172.0` | `observed` | `turn/interrupt` (`{threadId, turnId}`) returns `{}` and ends only the targeted turn with `turn/completed` (`status: "interrupted"`). The thread remains usable. |
| 6. Structured output | `0.172.0` | `observed` | Native `outputSchema` on `turn/start` constrains the final `agentMessage.text` to schema-conformant JSON. |
| 7. Model and effort scope | `0.172.0` | `observed` | `model` applies at `thread/start`, `thread/resume`, or `turn/start`. `effort` applies per turn via `turn/start` (`reasoningEffort` default returned on `thread/start`). |
| 8. MCP server injection | `0.172.0` | `observed` | Per-thread `config.mcp_servers` in `thread/start`/`thread/resume` injects stdio MCP servers without putting secrets in `argv`. Launch-level `-c` overrides do not remove user-configured MCP servers. |
| 9. Process crash and EOF | `0.172.0` | `observed (partial)` | Live-observed: closing stdin exits cleanly with code `0` and stdout EOF; tracing logs write ANSI escapes to stderr only. Unobserved live: unplanned mid-turn process crash/SIGKILL on the real binary (closing an open turn with `TurnCompleted(Failed)` before `SessionClosed` on unexpected exit or EOF is implemented in `driver-codex-app` and covered by offline fake tests in `TASK-110`). |
| 10. Expired auth, quota, and rate limits | `0.172.0` | `unobserved` | Live expiry, quota exhaustion, and rate-limit faults were not provoked to avoid disturbing the account. Schema-declared codes exist in `ErrorNotification` (`unauthorized`, `usageLimitExceeded`, `rateLimitExceeded`, `sessionBudgetExceeded`, `apiKeySpendLimitExceeded`); `account/updated` and `account/rateLimits/updated` notifications (plus `account/rateLimits/read`) report auth mode, plan, usage percentage, and reset time. Isolated empty `CODEX_HOME` without `auth.json` was observed returning `account: null, requiresOpenaiAuth: true`. |
| 11. Inherited `HC_TERMINAL_ID` | `0.172.0` | `observed` | Inheriting `HC_TERMINAL_ID` emits zero terminal escape or OSC 7501 sequences on stdout (`STDOUT_ESC = False`); stderr contains only standard ANSI log colors. |
| 12. Provider configuration isolation | `0.172.0` | `observed (partial)` | Live-observed: per-thread `config` in `thread/start` removes hooks, memory, plugin/connector tools, and user MCP servers (by setting each server `enabled: false`), while keeping `~/.codex/AGENTS.md` and skills (2026-11-28). Using a separate `CODEX_HOME` containing only `auth.json` keeps the ChatGPT subscription login and removes `~/.codex/AGENTS.md` (`instructionSources: []`), user `config.toml`, hooks, and user MCP servers, while shared `~/.agents/skills/` still appear in `skills/list` (2026-11-30). Unobserved: whether separate `CODEX_HOME` alone suppresses cloud connectors/plugins without per-thread overrides. |
| 13. Native tool removal and containment | `0.172.0` | `observed (partial)` | Live-observed: `agents.enabled = false` removes sub-agent tools; `web_search = "disabled"` removes web search; disabling `features.shell_tool`, `features.unified_exec`, and `features.shell_snapshot` removes shell tools; disabling `features.plugins`, `features.apps`, and `apps._default.enabled` removes bundled plugin (`codex_app`, `cua_repl`) and hosted (`codex_apps`) MCP servers. Without the shell, no native file-read tool exists; `apply_patch` creates, modifies, and deletes workspace files without approval and prompts outside the workspace (2026-11-28, re-verified end-to-end in `TASK-127` with unattended file creation/modification and `output_schema` JSON). `TASK-127` verified live with a caller MCP server (`live_echo`) attached that `functions.exec` runs JavaScript in a V8 isolate with zero direct `fs`, `process`, `require`, `fetch`, or `WebSocket` APIs; `tools`/`ALL_TOOLS` expose only mediated host handles (`apply_patch`, `view_image`, declared caller MCP tools, MCP resource helpers, and clock/goal/image utilities), with shell, sub-agents, web search, user MCPs, plugins, and apps absent. On a non-ephemeral thread, sub-agents inherit a read-only sandbox, route `item/commandExecution/requestApproval` over the parent stdio stream with the child `threadId`, and respect host `decline`; on an ephemeral thread, sub-agent startup fails (`thread context could not be loaded`) (2026-11-30). Residual risk (`unobserved` live): whether a parent-denied approval is inherited silently by a sub-agent without re-prompting. |
| 14. Auth mode reporting and API key override | `0.172.0` | `observed (partial)` | Live-observed (2026-11-28, 2026-11-30, and `TASK-127`): `account/read` is callable immediately after `initialized`, before `thread/start` (and `account/updated` notifies changes), returning `account.type: "chatgpt"` + `planType` for subscription login, or `account: null` with `requiresOpenaiAuth: true` when logged out. Setting `OPENAI_API_KEY` in the subprocess environment did not override an existing ChatGPT `auth.json` (`account/read` stayed `"chatgpt"`) and returned `account: null` in an empty `CODEX_HOME`. `driver-codex-app` strips provider API-key variables from child environments via `dolgorae-driver-runtime` (`TASK-109`), and calls `account/read` before `thread/start` and `thread/resume`, rejecting explicit `apiKey` (`usage_billed`) with `DriverErrorKind::Auth`, falling back to `unknown`/`unverified` on JSON-RPC `-32601` or unrecognized `account.type` values, and failing closed on other RPC or transport errors. Residual risk (`unobserved` live to avoid disturbing subscription credentials): schema-declared `account.type: "apiKey"` response under live API-key authentication. |
| 15. Access-mode read and write scope | `0.172.0` | `observed` | Live-observed (`TASK-105` and `TASK-127`): `workspace-write` writes to `/tmp` without approval by default; setting `sandbox_workspace_write.exclude_slash_tmp = true`, `exclude_tmpdir_env_var = true`, and `network_access = false` excludes both temporary directories and disables network access, reflected in `thread/start` response `sandbox` and verified live by OS-sandbox denial (`operation not permitted`) of outside-workspace and `/tmp` writes and blocked network access (`curl` exit 7). `read-only` reports `{type: "readOnly", networkAccess: false}` and prevents writes. `TASK-127` verified live that both `read-only` and constrained `workspace-write` allow prompt-free reads outside the workspace and in `/tmp` (following OS permissions); `thread/start` reports no bounded read scope, so `driver-codex-app` reports `effective_settings.read_scope = { value: null, evidence: "unverified" }` and rejects `read_scope: { value: "workspace_only", required: true }` with `501 DRIVER_UNSUPPORTED`. |
| 16. Caller-supplied MCP server | `0.172.0` | `observed` | Runs outside the provider sandbox (2026-11-28). `mcpServerStatus/list` (`{threadId}`) reports per-server `runtimeStatus: "connected"`, `toolsError: null`, and the `tools` catalog; `driver-codex-app` verifies attachment pre-turn (`TASK-126`) and enforces the `allow` rule (`mcp_allow_enforcer: "dolgorae"`). `TASK-127` verified live attachment, `tool_count` reporting, silent execution of an allowed caller MCP tool call (`live_echo` / `ping_echo`) with zero caller interactions, `ToolActivity` (`mcp_server`, `outcome: "completed"`), and `env` secret redaction on `codex-cli 0.172.0`. |
| 17. Turn end after denied request | `0.172.0` | `observed` | Replying `{"decision": "decline"}` returns "rejected by user" to the model, lets the model finish with a final `agentMessage`, and emits `turn/completed` with `status: "completed"` (re-verified live in `TASK-127` alongside `ToolActivity` `outcome: "denied"` and `denied.reason: "declined"`). Replying `{"decision": "cancel"}` interrupts immediately and emits `turn/completed` with `status: "interrupted"` and no final answer. |
| 18. Web tool scope and observability | `0.172.0` | `observed (partial)` | Live-observed (`TASK-105` and `TASK-127`): completed `webSearch` items for `action.type: "search"` record `query` and `results` (titles, domains, snippets, URLs), and `action.type: "openPage"` directly fetches arbitrary caller-prompted URLs (verified live against `https://example.com` without a prior search; `WebToolMode::SearchAndFetch`). Schema-declared (`unobserved` live): `action.type: "findInPage"` (`{ pattern, url }`). `driver-codex-app` maps `webSearch` items (`search`, `openPage`, `findInPage`, and `results`) into `NormalizedEvent::ToolActivity` (`tool_name: "web_search"`, `query`, and deduplicated `urls`). |
| 19. Extra read-only directories (`read_roots`) | `0.172.0` | `observed` | `thread/start` has no native read-only root attachment parameter (`sandbox_workspace_write.writable_roots` grants write access; `runtimeWorkspaceRoots` is response metadata). Reads outside the workspace follow OS sandbox and filesystem permissions with no explicit read-root allowlist; `driver-codex-app` (`TASK-135`, live-verified in `TASK-127`) fails `required: true` with `DriverError::Unsupported` and proceeds with `unverified` `read_roots` and `read_scope` on `required: false`. |
| 20. Non-persistent provider history | `0.172.0` | `observed` | Supported natively via `thread/start` `"ephemeral": true` (live-verified end-to-end through `driver-codex-app` in `TASK-127`: `thread.ephemeral: true` reported, `session_capabilities.resume = false`, no rollout written, and `thread/resume` fails with `-32600` `no rollout found`). Note that sub-agent spawning failed on ephemeral threads. |

### 4.2 Claude Code (`2.1.339`; re-verified live from `2.1.337` / `2.1.332` baselines)

| Dimension | Version | Status | Verified behavior |
| --- | --- | --- | --- |
| 1. Launch arguments | `2.1.337` | `observed (partial)` | Live-tested and accepted (`TASK-117` on `2.1.337`): `-p`, `--verbose`, `--input-format stream-json`, `--output-format stream-json`, `--include-partial-messages`, `--replay-user-messages`, `--permission-prompts host`, `--permission-prompt-tool stdio`, `--permission-mode manual`, `--strict-mcp-config`, `--mcp-config`, `--setting-sources ""`, `--restricted`, `--tools` (including `--tools ""` and comma-separated tool lists), `--allowedTools`, `--disallowedTools`, `--add-dir`, `--no-session-persistence`, `--json-schema`, `--append-system-prompt`, `--session-id`, `--resume`, `--effort`, and `claude --version` (`"2.1.337 (Claude Code)"`); `--model` live-tested on `2.1.332` and confirmed in `2.1.337 --help`. Confirmed in `--help` (`unobserved` live in stream-json): `--permission-mode` values `acceptEdits`, `auto`, `bypassPermissions`, `dontAsk`, `plan`, and `--system-prompt`. |
| 2. Session start and resume | `2.1.337` | `observed` | `--session-id <uuid>` sets a fresh session ID; `--resume <id>` resumes a closed persisted session across fresh processes and recalls turn-1 context (`live_claude_smoke_opt_in`, which leaves a temp-workspace transcript under `~/.claude/projects` as required to verify persisted resume). `control_request` `initialize` returns `{commands, ...}`; `system/init` is not emitted until a user turn is submitted (and re-emits on each turn). |
| 3. Complete turn frames | `2.1.337` | `observed` | User prompt triggers `system` (`subtype: "init"` and `subtype: "status"`), echoed `user` (`isReplay: true`), `keep_alive`, `stream_event` deltas, `assistant` message blocks (`text`, `tool_use`), `rate_limit_event`, `user` (`tool_result` + `tool_result_meta`), and terminal `result` (`subtype`, `is_error`, `result`, optional `structured_output`, `stop_reason`, `usage`, `total_cost_usd`). |
| 4. Approval, permission, and question requests | `2.1.337` | `observed (partial)` | Live-observed (`2.1.332` and `2.1.337`): reverse `control_request` `can_use_tool` (`Write`, `Edit`, `WebSearch`, and `mcp__*` without `--allowedTools`) carries `{subtype, tool_name, input, tool_use_id, decision_reason?}` when both `--permission-prompts host` and `--permission-prompt-tool stdio` are passed; replies `behavior: "allow"` (requiring dict `updatedInput`) and `behavior: "deny"` (`message`, `interrupt: false`) were verified live (`live_claude_smoke_opt_in`, `live_claude_03`, `live_claude_04`, `live_claude_05c`). Unobserved live: `control_cancel_request`, `interrupt: true` on deny, `Bash` `can_use_tool` shapes, and `AskUserQuestion` over `stream-json`. |
| 5. Interrupt | `2.1.337` | `observed` | `control_request` `interrupt` returns `control_response` (`subtype: "success"`, `response: {"still_queued": []}`) and terminates only the active turn with `result` `subtype: "error_during_execution"`, `is_error: true`, `result: null` (`TurnTerminalStatus::Interrupted`). Verified live in `live_claude_smoke_opt_in` that the session remains usable for subsequent turns and closes cleanly. |
| 6. Structured output | `2.1.337` | `observed` | Native `--json-schema <schema>` adds the `StructuredOutput` tool and returns parsed JSON in `result.structured_output` (verified live after unattended workspace edits in `live_claude_04`, `OutputSchemaSupport::NativeSessionOnly`). |
| 7. Model and effort scope | `2.1.337` | `observed` | `--effort` (`low`, `medium`, `high`, `xhigh`, `max`) takes effect at launch on `2.1.337` (`--model` verified on `2.1.332`, confirmed in `2.1.337 --help`; `system/init` reports resolved `model`, e.g. `"claude-opus-5-5"`). `control_request` `set_model` switches model mid-session (`{"model": "..."}`, verified on `2.1.332`). No per-turn effort override exists on the `user` NDJSON message. |
| 8. MCP server injection | `2.1.337` | `observed` | `--strict-mcp-config --mcp-config <0600-file>` injects only declared servers with zero secrets in `argv` or `mcp_status` (`config` omits `env`). On `2.1.337`, `control_request` `mcp_status` initially returns `status: "pending"` immediately after `initialize` and transitions within ~0.25–2 s to `status: "connected"` (with `tools: [...]`) or immediately to `status: "failed"` (`error: "ENOENT: ..."`) for nonexistent binaries (`live_claude_05a`/`05b`); `driver-claude-wire` polls `mcp_status` boundedly up to `INIT_TIMEOUT` while any declared caller server is `"pending"`. |
| 9. Process crash and EOF | `2.1.337` | `observed (partial)` | Live-observed: closing stdin exits cleanly with real `ExitProof` (`PgidEmptyStatus::Empty`, `live_claude_smoke_opt_in` and `live_claude_01`). Unobserved live: unplanned mid-turn process crash/SIGKILL on the real binary (closing an open turn with `TurnCompleted(Failed)` strictly before `SessionClosed` on unexpected EOF or fatal framing error is covered by offline fake and base conformance tests in `TASK-116`). |
| 10. Expired auth, quota, and rate limits | `2.1.337` / `2.1.332` | `unobserved` | Live expiry, quota exhaustion, and rate-limit faults were not provoked to avoid disturbing the account. An invalid `ANTHROPIC_API_KEY` in an isolated subprocess returned `result` (`subtype: "success"`, `is_error: true`, `result: "Invalid API key · Fix external API key"`) and exit code `1` (`2.1.332`). |
| 11. Inherited `HC_TERMINAL_ID` | `2.1.332` | `observed` | Inheriting `HC_TERMINAL_ID` produces zero terminal escape or OSC 7501 sequences on stdout or stderr (`TASK-105` on `2.1.332`; not separately re-probed on `2.1.337`). |
| 12. Provider configuration isolation | `2.1.337` | `observed` | Live-verified (`TASK-117` on `2.1.337`, direct CLI comparison + `live_claude_02`): compared against an unisolated session on the same machine that loaded workspace hooks, user MCPs, marketplace plugins, and hosted `claude.ai` connectors (`mcp__claude_ai_Claude_Docs__*`, `mcp__claude_ai_Google_Drive__*`), passing `--setting-sources ""` + `--strict-mcp-config --mcp-config <0600-file>` (even without `--restricted`) kept the OAuth subscription login, did not fire workspace `.claude/settings.json` hooks, ignored workspace `apiKeyHelper`, produced `mcp_servers: []`, removed all user/marketplace plugins and hosted `claude.ai` connectors (leaving only `@builtin` plugins), excluded both `CLAUDE.md` and `AGENTS.md`, and removed user/workspace/plugin skills (leaving only built-in slash commands). Without `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`, Claude still included its auto-memory system prompt section; adding `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` removed the auto-memory section (`live_claude_02`). `driver-claude-wire` therefore reports `config_isolation.group_1` as `dolgorae_enforced` (`isolated: true`, cross-checked against `system/init`) and `group_2` as `isolated: true` with `evidence: "unverified"` (no protocol confirmation of instruction/memory suppression). |
| 13. Native tool removal and containment | `2.1.337` | `observed` | Live-verified (`TASK-117` on `2.1.337`): `--tools ""` removes all built-in tools (`tools: ["mcp__live_echo__ping_echo"]` when only `live_echo` is attached, `live_claude_05a`); `--tools Read,Edit,Write,MultiEdit,NotebookEdit,Glob,Grep` with `--restricted` exposes `["Edit", "Glob", "Grep", "NotebookEdit", "Read", "Write"]` (`MultiEdit` is accepted without error and folded into `Edit` on `2.1.337`; `Bash`, `WebFetch`, `WebSearch`, and `Agent` are all absent). `--restricted` ignores user/project/local settings and confines file tools to working directories (`--add-dir` included); the `--restricted` + denylist variant without an explicit `tool_surface` constraint is carried forward from the `2.1.332` baseline observation. There is no native file-delete tool. |
| 14. Auth mode reporting and API key override | `2.1.337` | `observed` | Live-verified (`TASK-117` on `2.1.337`): `claude auth status --json` works before session creation and reports `loggedIn: true`, `authMethod: "claude.ai"`, `apiProvider: "firstParty"`, `subscriptionType: "max"` (and in a workspace with `.claude/settings.json` `apiKeyHelper`, reports `authMethod: "api_key_helper"`, `apiKeySource: "apiKeyHelper"` without executing the helper). `driver-claude-wire` strips all seven shared provider API-key variables, the four Claude billing/cloud override variables (`ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX`, `CLAUDE_CODE_USE_FOUNDRY`), `DOLGORAE_ACTOR_TOKEN`, and inherited `AQUARIUM_CONTEXT` across all spawns (verified live with poisoned parent env in `live_claude_01`), runs `claude auth status --json` in the private `0700` temp dir without workspace settings when `--setting-sources ""`/`--restricted` ignores workspace settings (or in `spec.workspace` for unconstrained sessions), and re-checks `system/init` `apiKeySource` post-creation with immediate kill-switch + durable Core snapshot persistence (`TASK-134`). |
| 15. Access-mode read and write scope | `2.1.337` | `observed (partial)` | Live-verified (`TASK-117` on `2.1.337`, `live_claude_02` and `live_claude_04`): `--restricted` confines file tools to the workspace and `--add-dir` directories and refuses outside-workspace `Read` and `/tmp` `Write` outright (`is_error: true`, `"--restricted confines the file tools to the working directory"`), while allowing in-workspace `Write`/`Edit` auto-approved under `AutoApproveScoped` with zero caller round trips (`live_claude_04`). `driver-claude-wire` preserves unconstrained Stage-1 launch arguments when no constraints are requested, always launches with `--permission-mode manual`, and evaluates `can_use_tool` with `os_sandboxed = false`. Live read/write boundaries against `/tmp` and outside-workspace paths without `--restricted` remain `unobserved`. |
| 16. Caller-supplied MCP server | `2.1.337` | `observed` | Runs outside any provider sandbox (`2.1.332` and `2.1.337`). Verified live in `live_claude_05a` (`claude 2.1.337`): passing `--allowedTools mcp__live_echo__*` allows declared caller MCP tool calls silently at the provider level (`tool_result_meta.permission_decision: {decision: "accept", source: "config", reason_type: "rule"}`, zero `can_use_tool` prompts under `ApprovalPolicy::AutoDeny`, `mcp_allow_enforcer: "provider"`), with `ToolActivity.mcp_server == Some("live_echo")` and zero `env` secret leakage. Nonexistent MCP binaries fail pre-turn via `mcp_status` with `DriverError::Unsupported` (`live_claude_05b`). |
| 17. Turn end after denied request | `2.1.337` | `observed` | Denying `can_use_tool` with `behavior: "deny", interrupt: false` returns the denial message to the tool call, emits `ToolActivity` with `outcome: Denied`, and ends the turn cleanly with `result` (`subtype: "success"`, `is_error: false`, `stop_reason: "end_turn"`) and an assistant explanation (re-verified live in `live_claude_03`). |
| 18. Web tool scope and observability | `2.1.337` | `observed (partial)` | Live-verified (`TASK-117` on `2.1.337`, `live_claude_05c`): under `--permission-mode manual` + `--restricted --tools Read,Glob,Grep,WebSearch`, `WebSearch` prompts `can_use_tool` (`InteractionKind::PermissionRequest`), `WebFetch` is absent from `system/init.tools`, `assistant` `tool_use` exposes `input.query`, and `user` `tool_result` exposes `Links: [{title, url}, ...]` parsed into `ToolActivity.query` and deduplicated `urls` (19 URLs observed live). Unobserved live: invoking `WebFetch` against arbitrary URLs. |
| 19. Extra read-only directories (`read_roots`) | `2.1.337` | `observed` | Live-verified (`TASK-117` on `2.1.337`, `live_claude_03` + direct CLI probe): `--restricted` + `--add-dir <dir>` permits prompt-free `Read` inside `<dir>` while blocking reads/writes outside workspace + `<dir>`, and `Write`/`Edit` targeting `<dir>` triggers `can_use_tool` (`tool_name: "Write"` / `"Edit"`), which `driver-claude-wire` hard-denies via `changes_touch_any_root` across all approval policies (`"writes to read_roots are denied"`, file not created/modified on disk). |
| 20. Non-persistent provider history | `2.1.337` | `observed` | Live-verified (`TASK-117` on `2.1.337`, `live_claude_01`): `--no-session-persistence` writes no session transcript to disk, sets `session_capabilities.resume = Some(false)`, and a subsequent `--resume <id>` exits immediately before `initialize` with code `1` and stderr `No conversation found with session ID: <id>` (`DriverError::ProcessExited`). |

### 4.3 Agy (`1.5.25`; re-verified live in `TASK-114` from `1.5.20` / `1.5.19` baselines)

| Dimension | Version | Status | Verified behavior |
| --- | --- | --- | --- |
| 1. Launch arguments | `1.5.25` | `observed (partial)` | Live-tested and accepted: `agy acp --stdio --process-per-session`, `--gemini-dir <dir>`, `--include-default-customizations=false`, `--add-dir <dir>`, and `--sandbox`; `agy --version` outputs plain `"1.5.25"` (no `"agy "` prefix); `--app-data-dir` rejects absolute paths (`must not be absolute`). Confirmed in `--help` (`unobserved` live): `--dangerously-skip-permissions`. |
| 2. Session start and resume | `1.5.25` | `observed` | `initialize`, `session/new`, `session/resume`, and `session/close` all succeed (`session/resume` restores a closed session across fresh processes and recalls turn-1 context in `live_agy_acp_smoke`). `agentCapabilities` advertises both camelCase and snake_case keys, including `sessionCapabilities: {resume, close, load, list, additionalDirectories, fork}`. |
| 3. Complete turn frames | `1.5.25` | `observed` | `session/prompt` emits `session/update` notifications (`available_commands_update`, `config_option_update`, `usage_update`, `session_info_update`, `agent_thought_chunk`, `agent_message_chunk`, `tool_call`, `tool_call_update`) and returns `{stopReason: "end_turn", usage: {...}}`. |
| 4. Approval, permission, and question requests | `1.5.25` | `observed (partial)` | Live-observed: `session/request_permission` carries `{sessionId, toolCall: {toolCallId, title, kind, locations?, rawInput?}, options}` with two options on `1.5.25`: `optionId: "allow"` (`allow_once`) and `optionId: "deny"` (`reject_once`). Observed `toolCall.kind` values on `session/request_permission` include `read`, `edit`, `execute`, and `other` (used for MCP calls); `kind: "search"` was observed on unprompted `search_web` `tool_call`/`tool_call_update` frames (row 18), not on `session/request_permission`. Unobserved live: any separate structured user-question RPC, a `search` permission prompt, or additional permission option kinds beyond `allow_once` / `reject_once`. |
| 5. Interrupt | `1.5.25` | `observed` | Notification `session/cancel` (`{sessionId}`) has no JSON-RPC response, terminates the active `session/prompt` with `stopReason: "cancelled"` (`TurnTerminalStatus::Interrupted` in `live_agy_acp_smoke`), and leaves the session usable or cleanly closable. |
| 6. Structured output | `1.5.25` | `observed` | No native `outputSchema` parameter exists in ACP v1; `TASK-114` verified live (`live_agy_04`) that appended system-prompt schema guidance (`OutputSchemaSupport::PromptValidated`, `native_enforcement: false`) produces valid JSON conforming strictly to the schema after unattended workspace edits. |
| 7. Model and effort scope | `1.5.25` | `observed` | Session-scoped via `session/set_model` and `session/set_config_option` (`configId: "model"`, `"thought_level"`, `"mode"`), returning updated `configOptions`. Changes persist across later turns in the same session and are not scoped to one turn. |
| 8. MCP server injection | `1.5.25` | `observed` | `session/new` `mcpServers` accepts stdio entries with `env` encoded as `[{"name": ..., "value": ...}]` (zero secrets in `argv`), but silently succeeds even when given a nonexistent MCP command and returns no attach status field on `session/new` (`supports_caller_mcp_attach_verification()` remains `false`). |
| 9. Process crash and EOF | `1.5.25` | `observed (partial)` | Live-observed: closing stdin exits cleanly with code `0` and stdout EOF (after `session/cancel`, worker teardown can occasionally exceed `500 ms` `CLOSE_GRACE` and trigger PGID `SIGKILL` fallback cleanly). Unobserved live: unplanned mid-turn process crash/SIGKILL on the real binary (exercised by offline fake crash tests). |
| 10. Expired auth, quota, and rate limits | `1.5.25` | `observed (partial)` | Live-observed: unauthenticated `session/new` / `session/resume` returns JSON-RPC error `-32000: Authentication required` (classified as `DriverErrorKind::Auth` with `native_code: "-32000"`). Quota exhaustion and rate-limit faults were not provoked to avoid disturbing the account. |
| 11. Inherited `HC_TERMINAL_ID` | `1.5.20` | `observed` | Inheriting `HC_TERMINAL_ID` produces zero terminal escape or OSC 7501 sequences on stdout or stderr (`TASK-105` on `1.5.20`; not separately re-probed on `1.5.25`). |
| 12. Provider configuration isolation | `1.5.25` | `observed (partial)` | Live-observed (`TASK-114` on `1.5.25`): (a) direct CLI probes confirmed `--gemini-dir <tmp> --include-default-customizations=false` with `current_dir(&spec.workspace)` excludes `~/.gemini/config/` (user rules, skills, plugins, ambient MCP servers, and user `hooks.json`) and restores `session/request_permission` (`kind: "read"`) prompting for outside-workspace `read_file` on both parent and `invoke_subagent` calls when Keychain supplies silent sign-in (whereas unisolated `~/.gemini` permitted outside-workspace reads without prompting, and without `current_dir`, parent-process CWD `AGENTS.md` leaked); (b) driver live test `live_agy_02c` confirmed workspace-local `.agents/hooks.json` still runs (justifying `hooks_removed: false` / `unverified`), while `ReadOnly` `session/request_permission` hard-deny still blocks `write_file` even when a `PreToolUse` hook returns `{"decision":"allow"}`; (c) direct CLI and driver tests confirmed file-backed `~/.gemini/antigravity-cli/antigravity-oauth-token` fails `session/new` with `-32000: Authentication required` under `--gemini-dir <tmp>` (`config_isolation: optional(true)` falls back once unisolated reporting all-`false`/`unverified`, while `required(true)` stays fail-closed) and `--include-default-customizations=false` alone does not exclude `~/.gemini/config/`. Unobserved live (`DF-V2-008`): real saved Agy user-level write permission grants ("Always Allow" for edits) under `--gemini-dir`. |
| 13. Native tool removal and containment | `1.5.25` | `observed (partial)` | Live-observed (`TASK-114` on `1.5.25`): no launch flag or RPC removes individual built-in tools; containment relies on `session/request_permission` and mode selection. `search_web` runs without permission and cannot be removed. `invoke_subagent` starts without a `session/request_permission` prompt, while child subagent `write_file`, `run_command`, and (when isolated via `--gemini-dir`) outside-workspace `read_file` calls propagate to parent ACP `session/request_permission` and fail when denied (`live_agy_03d`; unisolated `~/.gemini` settings permitted outside-workspace reads without prompting, and subagent network egress remains `unobserved`). Under `--sandbox`, `run_command` writes outside `$TMPDIR`, to `read_roots`, and (in `default` mode, direct CLI probe) to workspace fail with `EPERM`, while `accept-edits` allows workspace shell writes (direct CLI probe), `/tmp` and `$TMPDIR` writes still succeed (`TMP_WRITE_RC=0`, `TMPDIR_WRITE_RC=0`, `live_agy_03b`), and shell network egress is blocked in an empty `--gemini-dir` (direct CLI probe) but follows `~/.gemini` user settings when unisolated (`live_agy_03b`). Native `write_file` runs in-process outside the terminal sandbox. |
| 14. Auth mode reporting and API key override | `1.5.25` / `1.5.20` | `observed (partial)` | Live-observed (`1.5.19`–`1.5.25`, `live_agy_01` on `1.5.25`): subscription tier metadata is returned immediately in `session/new` `_meta.antigravity.tier` before session creation returns (`AuthMode::Subscription`, `provider_reported`). Direct CLI `GEMINI_API_KEY` non-override alongside Google OAuth was observed on `1.5.20` (`TASK-105`, not re-probed on `1.5.25`). `driver-agy-acp` strips the 7 shared API-key variables (`TASK-112`, expanded in `TASK-145`) plus `GOOGLE_GENAI_USE_VERTEXAI` and rejects `usage_billed` pre-creation (`TASK-133`). Unobserved: pure API-key authentication without an active Google OAuth login (testing would risk disturbing global login state). |
| 15. Access-mode read and write scope | `1.5.25` | `observed` | Live-observed (`TASK-114` on `1.5.25`): reading outside the workspace prompts (`kind: "read"`) under `--gemini-dir` isolation (both parent and child `invoke_subagent`), while unisolated `~/.gemini` settings permitted outside-workspace reads without prompting, and workspace / `--add-dir` reads are prompt-free. Under `AccessMode::ReadOnly`, `session/set_mode("default")` + driver-side `FileChangeApproval` hard-deny blocks edits even with a `PreToolUse` allow hook (`live_agy_02c`); under `AccessMode::WorkspaceWrite` + `AutoApproveScoped` in `default` mode, canonicalizing `workspace` and `FileChangeApproval` paths via `canonicalize_interaction_paths` lets in-workspace `write_file`/`edit_file` auto-approve with zero caller round trips even across symlinked workspace roots (`live_agy_04`). Under `--sandbox`, `/tmp` and `$TMPDIR` shell writes remain permitted (`live_agy_03b`), so `write_scope` and `read_scope` stay `unverified`. There is no native file-delete tool. |
| 16. Caller-supplied MCP server | `1.5.25` | `observed` | Runs outside any provider sandbox (`1.5.19`–`1.5.25`). Every MCP tool call triggers `session/request_permission` (`kind: "other"`, `name: "mcp_<server>_<tool>"`, `title: "Run mcp_<server>_<tool>"`, with no separate structured server-identity field); `driver-agy-acp` (`TASK-133`) enforces the silent `allow_once` rule (`mcp_allow_enforcer: "dolgorae"`) for caller-declared calls (verified live with `live_echo` in `live_agy_05a` under `AutoDeny` with zero `InteractionRequested` events) and `"dolgorae"` mailbox calls while continuing to subject distinct undeclared ambient MCPs (see specs §13.6 flat-prefix residual) and form/URL elicitations to `approval_policy` (verified offline in `agy_constraints.rs`). |
| 17. Turn end after denied request | `1.5.25` | `observed` | Rejecting `session/request_permission` (`optionId: "deny"`) ends `session/prompt` with `stopReason: "end_turn"` and no `agent_message_chunk`. The session stays usable for later turns (`1.5.19`–`1.5.25`). |
| 18. Web tool scope and observability | `1.5.25` | `observed` | `search_web` runs without permission, performs web search only (no arbitrary URL fetch tool in the default ACP surface), and cannot be removed. `tool_call` and `tool_call_update` record `name: "search_web"`, `kind: "search"`, and `args.query` / `rawInput.query` (verified live in `live_agy_05c`), with empty `urls` / no returned URL list exposed. |
| 19. Extra read-only directories (`read_roots`) | `1.5.25` | `observed` | Live-observed (`TASK-114`, `live_agy_03c` under `AutoApproveScoped`; offline tests cover all three approval policies): passing `--add-dir <dir>` allows prompt-free reads inside `<dir>`, while writing to `<dir>` triggers `session/request_permission` (`kind: "edit"` with target path in `locations`) and `driver-agy-acp` hard-denies it (including symlink, `..`, non-existent, and dangling-symlink paths verified offline). Because Agy has no native read-only directory mount flag and non-sandboxed shell commands or unisolated user permission grants can bypass ACP prompts, `driver-agy-acp` keeps `features.read_roots = Some(false)` and reports non-empty `read_roots` as `{ value: null, evidence: "unverified" }`. |
| 20. Non-persistent provider history | `1.5.25` | `observed` | No non-persistent session flag or `session/new` parameter exists in `agy 1.5.25`; `non_persistent_history: required(true)` fails with `Unsupported` and sessions remain resumable via `session/resume` after `session/close` (`live_agy_01`, `live_agy_acp_smoke`). |

### 4.4 Grok Build CLI v2.0 (`2.0.21`; `TASK-144` characterization, 2026-12-16)

| Dimension | Version | Status | Verified behavior |
| --- | --- | --- | --- |
| 1. Launch arguments | `2.0.21` | `observed` | `grok --permission-mode default agent --no-leader stdio` launches ACP v1 over stdio; `grok --version` prints `grok 2.0.21 (87734434fd21, public 1.0.112) [unified]`. `agent --reasoning-effort high stdio` warns `--reasoning-effort has no effect on Grok's background service`. |
| 2. Session start and resume | `2.0.21` | `observed` | `initialize` returns `protocolVersion: 1`, `sessionCapabilities: {list, resume, close}`, `_meta.agentVersion: "2.0.21"`; `session/new` returns `sessionId`, `modes`, `models`, `configOptions`; `session/resume` resumes persisted sessions across fresh processes; `session/close` returns `{_meta: {"x.ai/closeOutcome": "closed"}}`. |
| 3. Complete turn frames | `2.0.21` | `observed` | `session/prompt` emits `session/update` (`agent_thought_chunk`, `agent_message_chunk`, `tool_call`, `tool_call_update`, `available_commands_update`) plus `_x.ai/*` notifications and finishes with `{stopReason, _meta: {modelId, usage: {inputTokens, outputTokens, totalTokens, cachedReadTokens, reasoningTokens}}}`. |
| 4. Approval, permission, and question requests | `2.0.21` | `observed (partial)` | Live-observed: `session/request_permission` for shell (`kind: "execute"`, `rawInput.variant: "Bash"`), file writes (`kind: "edit"`, `rawInput.variant: "Write"`, `file_path`), and MCP tools (`kind: "other"`, `rawInput.variant: "MCPTool"`, `tool_name: "<server>__<tool>"`), with `options` (`allow_always`, `allow_once`, `reject_once`). Replied with `{"outcome": {"outcome": "selected", "optionId": "..."}}`. |
| 5. Interrupt | `2.0.21` | `observed` | `session/cancel` (`{sessionId}`) terminates the active turn with `stopReason: "cancelled"` and `_meta.cancellationCategory: "MidTurnAbort"`; subsequent turns succeed normally. |
| 6. Structured output | `2.0.21` | `observed` | ACP v1 lacks native `outputSchema` on `session/prompt`; `driver-grok-acp` uses `OutputSchemaSupport::PromptValidated` + Core JSON Schema validation (`dolgorae_enforced`). |
| 7. Model and effort scope | `2.0.21` | `observed` | Session-scoped via `session/set_model` (`{sessionId, modelId}`) and `session/set_config_option` (`{sessionId, configId: "reasoning_effort", value}` with `low`/`medium`/`high`/`xhigh`). (`thought_level` returns `-32602`.) |
| 8. MCP server injection | `2.0.21` | `observed` | `session/new` `mcpServers` injects stdio MCP servers (`env: [{"name","value"}]`) and starts them asynchronously on the first turn; `session/new` succeeds even for nonexistent binaries without reporting attach status (`supports_caller_mcp_attach_verification() == false`). |
| 9. Process crash and EOF | `2.0.21` | `observed (partial)` | Live-observed: `session/close` + closing stdin exits cleanly; closing stdin without `session/close` can leave the process alive past 5 s, requiring PGID `SIGTERM`/`SIGKILL` teardown (`SupervisedProcess`). |
| 10. Expired auth, quota, and rate limits | `2.0.21` | `observed (partial)` | Live-observed: unauthenticated `session/new` returns JSON-RPC `-32000: Authentication required` (`DriverErrorKind::Auth`). Quota/rate-limit faults not provoked on live account. |
| 11. Inherited `HC_TERMINAL_ID` | `2.0.21` | `unobserved` | Not separately probed on `2.0.21`; stdout carries pure JSON-RPC NDJSON frames. |
| 12. Provider configuration isolation | `2.0.21` | `observed` | Setting `GROK_HOME=<tmp>` with copied `auth.json` keeps auth (`isAuthenticated: true`), but `grok agent --no-leader stdio` still loads `~/.grok` hooks (`user_prompt_submit`) and ambient user MCP servers (`total: 6`). `config_isolation` stays `unverified` (`required: true` -> `Unsupported`). |
| 13. Native tool removal and containment | `2.0.21` | `observed` | Top-level `--tools Read --sandbox enabled --disable-web-search --no-subagents --no-memory` before `agent --no-leader stdio` did not remove built-in tools (`Shell`, `Write`, `StrReplace`, `Read`, `SendToAgent`, etc. all remained available). `tool_surface` stays `unverified` (`required: true` -> `Unsupported`). |
| 14. Auth mode reporting and API key override | `2.0.21` | `observed (partial)` | `grok whoami --format json` reports `{status: "authenticated", isAuthenticated: true, hasAccessToken: true}` and `grok about --json` reports `subscriptionTier: "Super"`. Setting `CURSOR_API_KEY` immediately overrode cached OAuth (`isAuthenticated: false`, `subscriptionTier: null`), while `XAI_API_KEY` did not override OAuth. Both are scrubbed by `dolgorae-driver-runtime`. |
| 15. Access-mode read and write scope | `2.0.21` | `observed` | Under `--permission-mode default`, writes prompt via `session/request_permission` (`kind: "edit"`), and rejecting blocks file creation. Because top-level `--sandbox` is not enforced in `agent stdio`, `write_scope` and `read_scope` stay `unverified`. |
| 16. Caller-supplied MCP server | `2.0.21` | `observed` | Runs outside any provider sandbox. `session/request_permission` carries `rawInput: {"variant": "MCPTool", "tool_name": "<server>__<tool>"}` and completed `tool_call_update` carries `rawOutput: {"type": "MCP", "server_name": "<server>", "tool_name": "<tool>"}`. |
| 17. Turn end after denied request | `2.0.21` | `observed` | Answering `session/request_permission` with `reject-once` blocks tool execution and ends `session/prompt` with `stopReason: "cancelled"` (without `_meta.cancellationCategory: "MidTurnAbort"`). `driver-grok-acp` distinguishes explicit host turn cancellation (`cancelling`) from denial-ended `cancelled` so denial-ended turns emit `TurnTerminalStatus::Completed`. |
| 18. Web tool scope and observability | `2.0.21` | `observed (partial)` | `initialize._meta["x.ai/capabilities"].toolOverrides` lists `x_*` search flags as `false`; no verifiable `web_search` removal toggle exists on `agent stdio` (`web_tool_mode: unknown`, `web_search` `required: true` -> `Unsupported`). |
| 19. Extra read-only directories (`read_roots`) | `2.0.21` | `observed (partial)` | No native read-only root mount in `agent stdio`; `features.read_roots = Some(false)`, `[]` is `dolgorae_enforced([])`, non-empty `read_roots` fails `required: true` (`Unsupported`) and hard-denies `FileChangeApproval` writes targeting `read_roots` on `required: false`. |
| 20. Non-persistent provider history | `2.0.21` | `observed` | No ephemeral/non-persistent session flag or ACP parameter exists on `grok 2.0.21`; `features.non_persistent_history = Some(false)`. |

### 4.5 ZCode App-Server (`0.18.4` in `ZCode.app 4.2.1`; `TASK-148` characterization, 2026-12-20)

Live runs used a private `HOME`, private state directories, the bundled provider catalog, `GLM-5.4`, and temporary workspaces. "Static" means read from `zcode.cjs` and not exercised.

| Dimension | Version | Status | Verified behavior |
| --- | --- | --- | --- |
| 1. Launch arguments | `0.18.4` | `observed` | `ELECTRON_RUN_AS_NODE=1 ZCode zcode.cjs app-server --stdio` serves NDJSON on stdout; `--version` prints `0.18.4` in about 0.6 s and writes no files. |
| 2. Session start and resume | `0.18.4` | `observed` | `session/create`, `session/close` (`{closed: true}`), resume 73 ms after close, and resume in a new process all worked, with context recalled. An unknown session returns `-32004`. The session database is under `HOME`, so resume with a different `HOME` fails (`project.session-lineage-invalid`). |
| 3. Complete turn frames | `0.18.4` | `observed` | After `session/subscribe`, `turn.started`, `model.streaming`, `tool.updated`, `session.updated`, and `turn.completed` (`response`, `resultType`, `usage` with input, output, cache-read, and reasoning tokens). |
| 4. Approval, permission, and question requests | `0.18.4` | `observed (partial)` | `interaction/requestPermission` for `Bash` (high risk), `Write` and `Edit` (medium, path in `input.file_path`), `WebFetch`, MCP tools, and `Bash` inside a subagent; `interaction/requestUserInput` for `AskUserQuestion` and MCP form elicitation. A subagent's `Write` or `Edit` prompt and URL elicitation are `unobserved`. |
| 5. Interrupt | `0.18.4` | `observed` | `session/stop` returns `{}`; `turn.completed` with `resultType: "cancelled"` followed within 6 ms, and the next turn worked. |
| 6. Structured output | `0.18.4` | `observed` | No native schema: `session/send` rejects `outputSchema` with `-32602`. Prompted JSON worked, so the driver uses `PromptValidated` with core validation. |
| 7. Model and effort scope | `0.18.4` | `observed` | Session-scoped. `GLM-5.4` accepts `low`, `high`, and `max`; an unsupported level, or a `session/create` or `setModel` without a level, fails with `-32603`. |
| 8. MCP server injection | `0.18.4` | `observed` | Servers attach asynchronously and a missing binary does not fail `session/create`, and `mcp/list` reports `connected` with `toolCount`, or `failed` with the spawn error, only for its own connection. With one session and one `mcp/list`, the server started four times: two short `server/discover` probes and two full connections. The session's tool call used one of them and the next `mcp/list` used the other. |
| 9. Process crash and EOF | `0.18.4` | `observed` | SIGKILL during a turn gives EOF with no terminal frame, and the session resumes in a new process. Closing stdin exits with code 0 after 18 ms to 7.75 s. |
| 10. Expired auth, quota, and rate limits | `0.18.4` | `observed (partial)` | Live: a well-formed invalid key gives `turn.failed` with `attribution.reason: "auth_failed"`, HTTP 401, `retryable: false`; a malformed key gives `provider_not_configured`. Real key expiry is `unobserved`. Quota and rate limits were not provoked. Static: both use reason `rate_limited`, and `retryable: false` separates exhausted quota from a temporary limit; `provider_overloaded`, `context_exceeded`, `network_error`, and `timeout` also exist. |
| 11. Inherited `HC_TERMINAL_ID` | `0.18.4` | `observed` | No effect: all stdout lines stayed JSON and stderr was empty. |
| 12. Provider configuration isolation | `0.18.4` | `observed` | A private `HOME` removes user hooks and user MCP servers without losing the login, because the host supplies the key. Bundled plugins still load (5 MCP servers) until `plugins.enabled` is `false` in the private config. Workspace hooks did not run and workspace MCP servers stayed `untrusted`; ZCode stores workspace trust at user level, so the behavior in a workspace the user already trusted is `unobserved`. Shell commands also see the private `HOME`. With the real `HOME`, the user's MCP servers start (`TASK-151`); the 2026-12-17 planning baseline also reported a firing user hook there. |
| 13. Native tool removal and containment | `0.18.4` | `observed` | `toolAllowlist` and `toolDenylist` remove tools by exact name, including MCP tools, and subagents inherit both (§3b). ZCode does not ask for approval of a tool that `toolAllowlist` names (`TASK-151`). |
| 14. Auth mode reporting and API key override | `0.18.4` | `observed` | The protocol has no auth report; the mode comes from ZCode's own settings. Bogus `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `OPENAI_API_KEY`, `GOOGLE_GENERATIVE_AI_API_KEY`, and `AI_GATEWAY_API_KEY` plus Anthropic and OpenAI base URLs did not override the Coding Plan login, but reached shell commands. The full variable audit follows this table. |
| 15. Access-mode read and write scope | `0.18.4` | `observed` | No OS sandbox. In `build` mode, reads outside the workspace ran without a prompt through `Read` and through `cat`, `Write` and `Edit` prompted inside and outside the workspace and denial left the files unchanged, and an approved shell command wrote outside the workspace and used the network. `plan` blocked writes; `edit` approved workspace writes by itself; `yolo` and `guarded` skipped prompts; `auto` is not implemented. |
| 16. Caller-supplied MCP server | `0.18.4` | `observed` | Runs outside any sandbox. Every call prompts with `toolName: "mcp__<server>__<tool>"`, and results carry `display.serverName`. |
| 17. Turn end after denied request | `0.18.4` | `observed` | The tool does not run, the model explains, and the turn ends as `turn.completed` with `resultType: "success"`. |
| 18. Web tool scope and observability | `0.18.4` | `observed (partial)` | `WebSearch` runs without a prompt and can only be controlled by removing it. The query is in the `model.streaming` `tool_call` event (`payload.input.query`). Result URLs appear only as Markdown text in `tool.updated` (`payload.result.content`), with no separate list. Its input accepts only `query`, `allowed_domains`, and `blocked_domains` (static), and an address given to it was searched, not opened, so it is `search_only`. `WebFetch` prompts with the URL. Static: a built-in list of documentation hosts skips that prompt. |
| 19. Extra read-only directories (`read_roots`) | `0.18.4` | `observed` | `additionalDirectories` are readable without a prompt; `Write` and `Edit` there prompt, and denial blocks both. They add no read protection, because outside reads are already prompt-free. |
| 20. Non-persistent provider history | `0.18.4` | `observed` | Not available. `persistence: "deferred"` becomes persistent at the first turn; a deferred session closed before that cannot be resumed (`-32603`). State files are listed in §3b. |

Auth, base-URL, and billing variables that `zcode.cjs` reads. The audit is a string search, so a name built at run time could be missing. "Live" means a bogus value was set and the Coding Plan turn still worked.

| Variables | Purpose | Evidence | Driver |
| --- | --- | --- | --- |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL`, `OPENAI_API_KEY`, `OPENAI_BASE_URL`, `GOOGLE_GENERATIVE_AI_API_KEY`, `AI_GATEWAY_API_KEY` | SDK defaults for a provider without its own key or URL | live: no effect | strip |
| `ANTHROPIC_AUTH_TOKEN` | not referenced | live: no effect | strip as a precaution |
| `VERCEL_OIDC_TOKEN` | AI gateway login | static only | strip |
| `ZCODE_BASE_URL`, `ZCODE_ENDPOINT_ORIGIN`, `ZCODE_PRODUCTION_BASE_URL`, `ZCODE_TEST_BASE_URL` | ZCode service address | static only | strip (`ZCODE_*`) |
| `ZAI_BUSINESS_BASE_URL`, `ZAI_OAUTH_ORIGIN`, `ZAI_OAUTH_CLIENT_ID`, `ZAI_OAUTH_APP_ID`, and their `ZAI_PRODUCTION_*` / `ZAI_TEST_*` forms | Z.AI account and login address | static only | strip (`ZAI_*`) |
| `BIGMODEL_API_BASE_URL`, `BIGMODEL_PRODUCTION_API_BASE_URL`, `BIGMODEL_TEST_API_BASE_URL` | BigModel API address | static only | strip (`BIGMODEL_*`) |
| `ZCODE_OFFICIAL_ENDPOINT`, `ZCODE_OFFICIAL_ENDPOINT_TOKEN`, `ZCODE_OFFICIAL_MCP_DEV_TRUSTED_ORIGINS` | official MCP endpoint and trust | static only | strip (`ZCODE_*`) |
| `ZCODE_CREDENTIALS_FILE`, `ZCODE_CREDENTIAL_SECRET`, `ZCODE_CREDENTIAL_SECRET_FILE` | credential store location and key | static only | strip (`ZCODE_*`) |
| `ZCODE_ENV`, `ZCODE_BETA`, `ZCODE_RUNTIME_ENV` | environment selection; development mode loads a `.env` file | static only | strip (`ZCODE_*`) |
| `DOTENV_KEY` | decrypts a `.env` vault; only matters when a `.env` file is loaded | static only | keep |
| `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`, `ZCODE_HTTP_PROXY`, `ZCODE_NO_PROXY` | network proxy | static only | keep the standard names, strip `ZCODE_*` |

No separate billing variable was found. `ZAI_API_KEY`, `GLM_API_KEY`, `ZHIPU_API_KEY`, `ZHIPUAI_API_KEY`, `BIGMODEL_API_KEY`, `GEMINI_API_KEY`, and `GOOGLE_API_KEY` are not referenced.

Approval bypasses observed on `0.18.4`: a user-level `PreToolUse` hook that returns `allow` ran the tool although the host would have denied it, and a project grant saved by an earlier session let a new session run the command without a prompt. A permission setting in the project (`permission.allowedTools`, `autoApproveHighRisk`, and `mode: "yolo"` in `.zcode/config.json`, or `allowedTools` in `zcode.json`) approved nothing in a `build` session: the host was still asked for `Bash` and `Write`, and denial held. The same setting in the user-level config also had no effect. Static only: a user-level agent profile with a `permissionMode` that skips approvals (§3b, permission mode), and two exceptions that are built into ZCode and also hold with `config_isolation`: `WebFetch` for a fixed list of documentation sites, and `Write` or `Edit` of a file under `<workspace>/.zcode/workflow-drafts`. The driver removes `Write` and `Edit` from every read-only session, so the last exception concerns only sessions that may write.

## 5. Offline Fake Discrepancies

The offline Python fakes under `crates/drivers/*/tests/` were written before full
live characterization and aligned with the installed CLIs in `EPIC-028`,
`EPIC-029`, and `EPIC-030` as documented below. Intentional
synthetic scenarios that exist solely to test driver edge cases or tolerant
deserialization are labeled explicitly so they are preserved and not mistaken
for protocol drift.

### 5.1 `crates/drivers/driver-codex-app/tests/fake_codex.py` vs `codex-cli 0.172.0`

1. **Strict argv validation**: `fake_codex.py` accepts only `--version` or the
   exact argv `["app-server", "--stdio"]` and exits with code 2 on any other
   flag (real Codex also accepts `-c`, `--enable`, `--disable`, `--strict-config`,
   and `--listen`).
2. **`thread/start` and `thread/resume` response fields**:
   The fake reflects the requested `sandbox` mode, `config.sandbox_workspace_write`
   (`writableRoots` defaulting to `[]`, `networkAccess`, `excludeSlashTmp`,
   `excludeTmpdirEnvVar`), `model`, `approvalPolicy`, `thread.ephemeral`
   (`bool(params.get("ephemeral", False))` on `thread/start` and `False` on
   `thread/resume`, matching Codex `0.172.0` response schemas),
   `instructionSources` (defaulting to `["/home/fake/.codex/AGENTS.md"]`), and
   `disabledPluginIds` (controlled by `FAKE_CODEX_DISABLED_PLUGINS`), with test
   hooks `FAKE_CODEX_IGNORE_SANDBOX_CONFIG`, `FAKE_CODEX_OMIT_EPHEMERAL`,
   `FAKE_CODEX_EXTRA_WRITABLE_ROOT`, `FAKE_CODEX_WRITABLE_ROOTS_CWD`,
   `FAKE_CODEX_OMIT_WRITABLE_ROOTS`, `FAKE_CODEX_OMIT_INSTRUCTION_SOURCES`, and
   `FAKE_CODEX_UNREMOVABLE_WEB_SEARCH` (which echoes `webSearch: "live"`), and
   `FAKE_CODEX_RAW_WEB_SEARCH` (arbitrary JSON `webSearch` value). It still
   omits `modelProvider`, `approvalsReviewer`, `runtimeWorkspaceRoots`, and
   `multiAgentMode`; it records injected `config.mcp_servers` names for
   post-start `mcpServerStatus/list` (`threadId`) reporting, while still
   ignoring `config.features`, `config.agents`, `config.apps`,
   `config.web_search`, `outputSchema`, and `effort` during turns (producing
   hardcoded JSON text in `basic_stream`).
3. **`command` type in command items and approvals**: The fake sends `command`
   as a JSON array (`["cargo", "check"]`, `["echo", "hello"]`) in both
   `item/commandExecution/requestApproval` and `item/started`/`item/completed`
   `commandExecution` items; real Codex `0.172.0` sends a shell string
   (`"/bin/zsh -lc '...'"`).
4. **`turn/interrupt` response payload**: The fake returns
   `{"interrupted": true}`; real Codex `0.172.0` returns `{}`.
5. **Turn notification sequence and fields**: The fake omits
   `thread/status/changed`, `item/started`/`item/completed` for `userMessage`,
   `mcpServer/startupStatus/updated`, `turn/moderationMetadata`,
   `account/updated`, `account/rateLimits/updated`, and `turn.status: "inProgress"`
   on `turn/started`.
6. **Missing RPCs, items, MCP approval flow, and synthetic JSON-RPC error shape**:
   The fake implements `account/read` (controlled by `FAKE_CODEX_AUTH_MODE`,
   defaulting to `chatgpt` and supporting `apiKey`, `login_required`, `unknown`,
   `unrecognized`, `-32601` `unsupported`, and `-32000` `rpc_error`),
   `config/read` (controlled by `FAKE_CODEX_CONFIG_READ_MCPS` and
   `FAKE_CODEX_CONFIG_READ_RPC_ERROR`, defaulting to `-32601` so existing
   `mcpServerStatus/list` fallback tests remain exercised),
   `mcpServerStatus/list` (controlled by `FAKE_CODEX_USER_MCPS`,
   `FAKE_CODEX_INCLUDE_PLUGIN_AND_APP_MCPS`,
   `FAKE_CODEX_MCP_STATUS_UNSUPPORTED`, `FAKE_CODEX_MCP_STATUS_RPC_ERROR`,
   `FAKE_CODEX_MCP_STATUS_MIDPAGE_ERROR`, `FAKE_CODEX_MCP_STATUS_INFINITE_PAGES`,
   and post-start `threadId` hooks `FAKE_CODEX_ATTACH_*`), and `skills/list`
   (controlled by `FAKE_CODEX_SKILLS`, `FAKE_CODEX_SKILLS_UNSUPPORTED`, and
   `FAKE_CODEX_SKILLS_EXIT_CRASH`), and extended tool-activity items
   (`commandActions`, `fileChange` with `move_path`, `mcpToolCall`, `webSearch`
   with `search`/`openPage`/`findInPage`/`results`, `imageView`, and `declined`
   items via `tool_activity_extended`). It still does not implement
   `account/rateLimits/read`, `ephemeral: true` resume rejection (`-32600`),
   `collabAgentToolCall`/`subAgentActivity`, or live per-call MCP tool approval
   prompting (its synthetic `mcpServer/elicitation/request` scenarios,
   including `mcp_allow_mix` and `mcp_allow_named_mcp`, do not reproduce live
   per-call MCP tool approval). `fake_codex.py` emits
   `codexErrorInfo` codes on `error` notifications and a synthetic JSON-RPC
   `error.data.codexErrorInfo` rejection in `reject_turn_quota`; placing
   `codexErrorInfo` inside JSON-RPC `error.data` is a fake-only, unobserved
   assumption.
7. **`cancel` approval decision behavior**: The fake does not distinguish
   `decision: "cancel"` (immediate `turn/completed` with `status: "interrupted"`
   and no final answer) from `decision: "decline"` (`status: "completed"` with
   explanation).
8. **Intentional synthetic test scenarios (keep)**: `vendor/futureMetric`
   (tolerant unknown notification), `vendor/unknownReverseRequest` (unknown
   reverse request JSON-RPC error), `server_resolved_race` (resolved-before-reply
   race), `crash_now` (unplanned exit 42), `ack_then_exit` (EOF immediately
   after `turn/start` ack without `turn/started`), `slow_turn_ack` (overlapping
   `send_turn` rejection), `classified_errors` and `reject_turn_quota`
   (`codexErrorInfo` classification), and `spawn_grandchild` (PGID teardown
   verification).

### 5.2 `crates/drivers/driver-claude-wire/tests/fake_claude.py` vs `claude 2.1.339`

`TASK-116`, `TASK-134`, and `TASK-117` / `EPIC-030` aligned `fake_claude.py` with live
`claude 2.1.337` / `2.1.339` observations while preserving all 12 Stage-1 `fake_stdio.rs`
tests and all 5 intentional synthetic scenarios:

1. **Aligned in `TASK-116` and `TASK-117` (strict argv, handshake, approvals, results, and observed base conformance triggers)**:
   - Strictly validates every CLI flag against observed or `--help`-documented
     `claude 2.1.339` flags, exiting with code `1` and a stderr error on
     unknown flags or `-p --output-format stream-json` without `--verbose`,
     outputs `"2.1.339-fake (Fake Claude Code)"` on `--version` (so
     `fake_binary_qualified` remains `false` against `"2.1.339"`), and handles
     `auth status --json`.
   - Parses `--mcp-config`, enforces `--strict-mcp-config`, logs permissions
     (`0600`/`0700`), `disable_auto_memory`, and servers in
     `.fake_claude_startup.json` without leaking secrets to stdout, and wires
     `mcp_status`, `set_model`, and `set_permission_mode` control requests.
   - Defaults `init_mode` to `"on_first_turn"` (`initialize` returns
     `{"commands": [...]}` without premature `system/init`; `system/init` emits
     on turn 1 and re-emits on each subsequent turn with realistic
     `apiKeySource`, `permissionMode`, `model`, `tools`, `mcp_servers`,
     `plugins` (`@builtin` by default), and `claude_code_version: "2.1.339-fake"`),
     while keeping explicit `.fake_claude_mode.json` `"on_start"` and
     `"in_control_response"` overrides.
   - Validates matching `request_id`, valid `behavior` (`allow`/`deny`),
     mandatory dict `updatedInput` on allow, and question-text-keyed `answers`
     for `AskUserQuestion` (vendor Agent SDK doc shape, `unobserved` live),
     models denial-completed turns (`result(subtype: "success", is_error: false,
     stop_reason: "end_turn")`) with assistant explanations on conformance
     prompts, gates `structured_output` strictly on `--json-schema`
     (`stop_reason: "tool_use"` when present), and emits
     `result(subtype: "error_during_execution", is_error: true, result: null)`
     on `interrupt` while remaining ready for subsequent turns.
   - Implements deterministic base conformance triggers grounded in §4.2
     observations (`basic_stream`, `simple_ok`, `interrupt_me`,
     `interactive_all`, `auto_scoped_mix`, `readonly_file`, and
     `spawn_grandchild` emitting `GRANDCHILD_PID=<pid>`).
2. **Aligned in `TASK-134` and `TASK-117` (constraints, auth/fault hooks, pending `mcp_status`, and extended tool frames)**:
   - Simulates `--allowedTools` silent MCP allow bypass, `--restricted` dropping
     `Bash`/`WebFetch` in `system/init.tools`, `mcp_status` transient
     `"pending"` polling (`FAKE_CLAUDE_MCP_PENDING_POLLS`) and tool lists
     (`ping`/`status`), `WebSearch` `tool_use` and JSON `Links: [...]`
     `tool_result` frames, fault/auth hooks (`FAKE_CLAUDE_AUTH_MODE` including
     `bedrock`, `FAKE_CLAUDE_INIT_API_KEY_SOURCE`,
     `FAKE_CLAUDE_UNENFORCED_SANDBOX`, `FAKE_CLAUDE_UNREMOVABLE_WEB_SEARCH`,
     `FAKE_CLAUDE_FORCE_INIT_BASH`, `FAKE_CLAUDE_FORCE_INIT_WEB_SEARCH`,
     `FAKE_CLAUDE_LEAK_PLUGIN`, `FAKE_CLAUDE_LEAK_CONNECTOR`,
     `FAKE_CLAUDE_LEAK_MCP`, `FAKE_CLAUDE_AUTH_CWD_LOG`,
     `FAKE_CLAUDE_ATTACH_FAILED`), and constraint conformance triggers
     (`mcp_allow_mix`, `mcp_allow_form_and_url`, `tool_activity_extended`,
     `workspace_edit_structured`, `write_path:<path>`).
3. **Remaining lightweight fake simplifications (documented after `TASK-117`)**:
   - Does not emit auxiliary `system/status` or `rate_limit_event` frames, does
     not simulate `WebFetch` frames (unobserved live), and does not simulate
     `--no-session-persistence` resume rejection or real MCP server subprocesses
     (both covered live in `tests/live_claude_constraints.rs`).
4. **Intentional synthetic test scenarios and unverified frame-shape assumptions (keep)**:
   - `vendor_future_event` (tolerant unknown event), `future_hook_probe`
     (unknown control request error reply), `cancel_request`
     (`control_cancel_request` race), `crash_mid_turn` (unplanned exit 42),
     `spawn_grandchild` (PGID teardown verification), plus deterministic
     conformance/fault triggers and pre-turn fault fields whose exact wire
     shapes or mid-turn crash paths are test assumptions rather than live §4.2
     observations (`initialize` `restricted` / `sandbox_enforced` /
     `web_search_enabled` fault hooks, `crash_now`, `ack_then_exit`,
     `error_without_interrupt`, `reject_submission`, `classified_errors`
     `error`/`error_code` frames, `slow_turn_ack`, `oversized_line_mid_turn`,
     and pre-init exit).
   - Claude MCP server names are restricted pre-spawn to `[A-Za-z0-9_-]+` with
     no `__` and no leading/trailing `_` so `--allowedTools` comma-separated
     rules and `mcp__<server>__<tool>` parsing cannot be spoofed or split.

### 5.3 `crates/drivers/driver-agy-acp/tests/fake_agy_acp.py` vs `agy 1.5.25`

`TASK-113`, `TASK-133`, and `TASK-114` aligned default prompt-driven
`fake_agy_acp.py` behavior (when `FAKE_AGY_SCENARIO` is unset) with live
`agy 1.5.25` observations while preserving the explicit synthetic scenarios
required by `acp_conformance.rs` and `agy_runtime_env.rs` under
`FAKE_AGY_SCENARIO` / `FAKE_AGY_INTERLEAVED_NEW`:

1. **Aligned in `TASK-113` and `TASK-114` (default `1.5.25` mode)**:
   - Reports plain semver `1.5.25-fake` on `--version` (matching live
     `agy 1.5.25 --version` outputting `"1.5.25"` with no `"agy "` prefix) and
     `agentInfo: {"name": "Antigravity ACP Server", "version": "1.5.25-fake"}`,
     and logs `cwd` (`os.getcwd()`) on spawn so offline tests verify
     `current_dir(&spec.workspace)`.
   - `initialize` returns `authMethods`, `mcpCapabilities`, `promptCapabilities`,
     `auth`, `sessionCapabilities.{load, list, additionalDirectories}` plus
     conditional `resume`/`close`, `_meta.antigravity.{tier, systemPrompt}`,
     and dual camelCase + snake_case keys.
   - `session/new` and `session/resume` return `models`, `modes`, stateful
     `configOptions` (`model`, `thought_level`, `mode`), and
     `_meta.antigravity.tier`, emitting `available_commands_update`,
     `session_info_update`, and `usage_update` on the first `session/prompt`
     rather than before `session/new` completes.
   - `session/set_model`, `session/set_mode`, and `session/set_config_option`
     update session state and return `{configOptions: [...]}`.
   - Default permission prompts offer the two live `1.5.25` options
     (`optionId: "allow"` / `allow_once` and `optionId: "deny"` / `reject_once`)
     and end `session/prompt` immediately on denial with `stopReason: "end_turn"`,
     `1.5.25`-shaped `usage` (`cachedReadTokens`, `cachedWriteTokens`,
     `thoughtTokens`, `totalTokens`), and no `agent_message_chunk`.
2. **Aligned in `TASK-133` (constraints, strict argv, and extended tool frames)**:
   - Strictly validates `agy 1.5.25` ACP CLI arguments (`acp`, `--stdio`,
     `--process-per-session`, `--gemini-dir`, `--include-default-customizations`,
     `--add-dir`, `--sandbox`), exiting with code 2 on unknown flags and logging
     parsed arguments.
   - Adds fault/mode hooks (`FAKE_AGY_TIER_MODE`, `FAKE_AGY_MCP_ATTACH_FAIL`,
     `FAKE_AGY_MCP_STATUS_REPORT`, `FAKE_AGY_READ_ROOT_TARGET`) and constraint
     prompt triggers (`mcp_allow_mix`, `mcp_allow_form_and_url`,
     `tool_activity_extended` covering `read`/`edit`/`mcp`/`search_web`/
     `invoke_subagent`/`declined`/`failed`, `workspace_edit_structured`, and
     `read_roots_access`).
3. **Remaining lightweight fake simplifications (documented after `TASK-114`)**:
   - `initialize` omits `sessionCapabilities.fork` and
     `_meta.antigravity.autoReview`, and turns omit `config_option_update`
     notifications (none are consumed by `driver-agy-acp`); `session/resume`
     echoes any supplied `sessionId` without checking persisted session
     storage; `FAKE_AGY_AUTH_REQUIRED_ON_GEMINI_DIR=1` and
     `FAKE_AGY_EDIT_TARGET` provide offline hooks for `-32000` optional
     isolation fallback and symlink-root / symlink-escape edit paths; and
     synthetic defensive triggers (`result.content` / `result.text` /
     `agent_message`, `sessionUpdate: "error"`, `-32001` / `-32005`
     `data.code`, and `-32601` / `-32602` `thought_level` errors) stay
     preserved to cover tolerant deserialization and error classification
     alongside live-observed `-32000: Authentication required`.
4. **Intentional synthetic test scenarios (keep)**: shared base conformance
   triggers (`basic_stream`, `simple_ok`, `interrupt_me`, `crash_now`,
   `ack_then_exit`, `reject_turn_quota`, `slow_turn_ack`, `approval_all`,
   `auto_scoped_mix`, `readonly_file`, `classified_errors`, `spawn_grandchild`),
   defensive unstreamed/error test triggers (`prompt_content_only`,
   `prompt_text_only`, `agent_message_update_only`, `post_start_error`,
   `report_effort`, `FAKE_AGY_OMIT_THOUGHT_LEVEL=1`, invalid/unsupported effort
   codes `-32601`/`-32602`), interleaved pre-`session/new` notifications
   (`FAKE_AGY_INTERLEAVED_NEW=1` or explicit `FAKE_AGY_SCENARIO` for concurrent
   notification routing while awaiting RPC responses), multi-branch approval
   sweep and synthetic `kind: "fetch"` (`policy_matrix`,
   `interactive_permissions`, `readonly_interactive` kept alongside `1.5.25`-accurate
   default denial), `future_vendor_widget` (tolerant unknown update),
   `readonly_switch_mode` (mode-escalation hard deny), `scoped_allow_always_only`
   (policy refusal when only `allow_always` is offered), `unknown_and_crash`
   (exit 42), and `ignore_term` (SIGKILL fallback reaper verification).

### 5.4 `crates/drivers/driver-grok-acp/tests/fake_grok_acp.py` vs `grok 2.0.21`

1. **Strict argv validation**: `fake_grok_acp.py` accepts only `--version`,
   `whoami --format json`, `about --json`, `--mcp-stub`, or the exact ACP argv
   `["--permission-mode", "default", "agent", "--no-leader", "stdio"]` and exits
   with code 2 on any other flag so unverified top-level flags (such as
   `--tools` or `--sandbox`) fail offline tests loudly.
2. **Auth and version shapes**: `--version` emits `grok <ver> (...) [unified]`,
   `initialize` emits `_meta.agentVersion: <ver>`, `whoami`/`about` honor
   `FAKE_GROK_AUTH_MODE` (`subscription`, `usage_billed`, `login_required`,
   `unknown`), and `FAKE_GROK_AUTH_FAIL_SESSION=1` exercises the live `-32000:
   Authentication required` rejection path.
3. **Wire parity and synthetic edge triggers**: Emits `_x.ai/turn_metrics`
   notifications, `_meta.usage` (`inputTokens`, `outputTokens`,
   `cachedReadTokens`, `reasoningTokens`), `configOptions` with
   `reasoning_effort` (rejecting unknown `configId` such as `thought_level` with
   `-32602`), `MCPTool` `<server>__<tool>` permission requests and
   `rawOutput.type == "MCP"` completions, and Grok's real denial-ended
   `stopReason: "cancelled"` (no `cancellationCategory`) versus explicit
   `session/cancel` (`_meta.cancellationCategory: "MidTurnAbort"`). Synthetic
   triggers (`reject_turn_quota`, `classified_errors`, `ack_then_exit`,
   `crash_now`, `spawn_grandchild`, `FAKE_GROK_MCP_ATTACH_FAIL`) exercise shared
   base and constraint conformance invariants and negative controls.

### 5.5 `crates/drivers/driver-zcode-app/tests/fake_zcode_app.py` vs `zcode 0.18.4`

1. **Two roles**: the fake is the app-server, and through the fake bundle that
   `make_fake_install.py` creates it is also the decryption helper. It accepts only
   `--version`, `app-server --stdio`, and, in the bundle, the script path before
   them or `-e <script>`. It exits when `ELECTRON_RUN_AS_NODE=1` is missing.
2. **Stricter than ZCode**: it rejects unknown request fields with `-32602` like
   ZCode, and it also rejects requests that ZCode accepts but `ADR-005` forbids: a
   provider other than the Coding Plan, a mode other than `build`,
   `persistAsWorkspaceLastUsed` that is not `false`, and provider files that are not
   private. `session/send` needs an `inputId`. A reply that breaks §3b fails the turn.
3. **Simplified**: the snapshot contains only the fields that the driver reads. The
   tool-call and usage events have fewer fields. Repeated requests arrive at once
   instead of after 1 s. Outside `build`, every tool runs without a request, although
   `edit` still asks for shell commands in ZCode. Tool lists are applied by exact name,
   the only plugin tool is `mcp__node_repl__js`, and every MCP server has one tool in the
   tool count. The account overlay is checked in full, but a wrong one
   fails at `session/create` with `-32603`, as observed. A missing
   `model.options.reasoningLevel` fails there too, and only `thoughtLevel` sets the
   level of a new session. `session/resume` ignores it. Earlier versions of the fake
   hid three defects of the driver: they accepted a new session without a level,
   applied `thoughtLevel` on resume, and asked for approval of a tool that an
   allowlist names. MCP servers are connected at once, so the fake never needs
   `WaitForMcpServers`.
4. **Synthetic**: these prompts produce states that were not seen live:
   - errors and leaks: `classified_errors` and the `leak_*` prompts;
   - process problems: `crash_now`, `ack_then_exit`, `go_deaf`, and `spawn_grandchild`;
   - unusual submissions: `slow_turn_ack`, `slow_reject_turn`, `reject_after_events`,
     `fail_before_start`, `wait_for_stop`, and `ignore_stop`;
   - messages of other turns: `late_events`, `foreign_requests`, and
     `repeat_subagent_request`;
   - constraints: a write request in a read-only session, whose denylist names `Write`
     (`readonly_file`), `count_tools` with a number above the real one, `write_paths` with
     relative or missing paths, MCP calls to a server that the session does not have
     (`mcp_allow_mix`, `tool_activity_extended`), and the URL elicitation of
     `mcp_allow_form_and_url`. ZCode offers MCP servers only form elicitation (static),
     so the shape of that request is an assumption.

   The same applies to the options `slow_close` and `refuse_level`. The helper role
   returns a configured result and does not decrypt; `src/decrypt_credential.js`
   itself is not run by the automated tests.
5. **Records**: the fake records only the environment variables that a test names in
   `record_env`, because the others can hold real secrets of the developer. The
   directory with the records is private.

## 6. Correlation Context Environment Hygiene (`ADR-003`, `TASK-139`)

Every Tier-1 driver (`driver-codex-app`, `driver-claude-wire`,
`driver-agy-acp`, `driver-grok-acp`, and `driver-zcode-app`) enforces the following process-environment contract on every
subprocess spawn. The reverse-request replies of `driver-zcode-app` never carry
correlation references (D11). Its credential helper is an exception to the "apply" rules below: it gets a cleared
environment with only `ELECTRON_RUN_AS_NODE`, `HOME`, and `PATH`, so inherited
`AQUARIUM_CONTEXT` and `DOLGORAE_ACTOR_TOKEN` are gone and `spec.env` is never
applied:

- **Two "provider" boundaries (D11, R1-15)**:
  - **Local provider CLI process**: receives `AQUARIUM_CONTEXT` in its OS
    process environment (`SessionSpec.env` / `ResumeSpec.env`, D13) composed by
    `dolgorae-core` as compact JSON `{"v":1,"refs":[...]}` holding the
    session's own `aq:dolgorae:session:<session_id>` and
    `aq:dolgorae:root-session:<root_session_id>` references followed by a
    contiguous prefix of at most `14` stored non-Dolgorae references fitting
    within `4,096` UTF-8 bytes.
  - **Model provider API and prompts**: prompts, role instructions, tool
    schemas, digests, idempotency keys, and requests sent to a remote model
    provider API never carry correlation references (D11).
- **Set-or-remove on every spawn (D13, R3-19)**:
  - On `probe()`, `start_session()`, and `resume_session()`, each driver removes
    any inherited `AQUARIUM_CONTEXT` and `DOLGORAE_ACTOR_TOKEN` from the child
    environment before spawning.
  - On `start_session()` and `resume_session()`, each driver applies
    `dolgorae_spi::sanitized_provider_env(&spec.env)`, which drops any
    `DOLGORAE_*` key so no `DOLGORAE_*` variable is ever added to the provider
    process environment. When `spec.env` supplies no `AQUARIUM_CONTEXT`, the
    variable stays unset in the child process.
- **Injected MCP entries**: `dolgorae-core` places the same composed
  `AQUARIUM_CONTEXT` value into `env` of every `McpServerInjection` it creates
  on both session start and resume so injected MCP servers receive the context
  regardless of whether a provider forwards process environment variables.
- **Live provider forwarding observations (`TASK-140`, extended for Grok in `TASK-144` / `TASK-147` and ZCode in `TASK-148`)**:
  The original three Tier-1 CLIs (`codex`, `claude`, `agy`) were observed directly
  (not through the Dolgorae daemon or drivers) on 2026-11-30 with Master's
  per-provider authorization, Grok (`2.0.21`) was observed on 2026-12-16, and ZCode (`0.18.4`) was observed
  on 2026-12-20, each inside an isolated temporary workspace with `AQUARIUM_CONTEXT` set in
  the provider process environment and two local stdio MCP echo servers
  registered: one without an explicit `AQUARIUM_CONTEXT` entry (to test
  implicit process-environment inheritance) and one with an explicit
  `AQUARIUM_CONTEXT` entry in the provider's native MCP server config (matching
  the format `dolgorae-core` emits for `McpServerInjection.env`).

  | Provider / Driver | CLI Version | Status | Reaches Provider-Run Command | Reaches Provider-Started MCP Server (Inherited Env) | Reaches Provider-Started MCP Server (Explicit MCP Config `env`) |
  | --- | --- | --- | --- | --- | --- |
  | Codex (`driver-codex-app`) | `codex-cli 0.172.0` | `observed` | Yes (exact match) | No (not forwarded without explicit `env`) | Yes (exact match) |
  | Claude Code (`driver-claude-wire`) | `2.1.332 (Claude Code)` | `observed` | Yes (exact match) | Yes (exact match) | Yes (exact match) |
  | Agy (`driver-agy-acp`) | `1.5.20` | `observed` | Yes (exact match) | Yes (exact match) | Yes (exact match) |
  | Grok (`driver-grok-acp`) | `2.0.21` | `observed` | Yes (exact match) | Unobserved separately | Yes (exact match) |
  | ZCode (`driver-zcode-app`) | `0.18.4` | `observed` | Yes (exact match) | Yes (exact match) | Yes (exact match) |

  Note: `codex-cli 0.172.0` forwards `AQUARIUM_CONTEXT` to shell commands it
  runs, but does not implicitly pass `AQUARIUM_CONTEXT` from its own process
  environment to stdio MCP servers configured without an explicit `env` entry.
  Passing `AQUARIUM_CONTEXT` explicitly in `config.mcp_servers.<name>.env`
  delivers the value cleanly on Codex as well as via the native explicit `env`
  config paths on Claude Code (`--mcp-config`), Agy (`session/new`
  `mcpServers[].env`), Grok (`session/new` `mcpServers[].env`), and ZCode
  (`session/create` and `session/resume` `mcpServers[].env`).

## 7. Revised SPI Contract Surface (`TASK-110`)

The provider-neutral SPI contract (`crates/dolgorae-spi/src/lib.rs`) exposes the
following structured types with tolerant-reader defaults so all Tier-1
drivers (`driver-codex-app`, `driver-agy-acp`, `driver-claude-wire` after
`TASK-116`, `driver-grok-acp` after `TASK-145`/`TASK-146`, and `driver-zcode-app`
after `TASK-149`/`TASK-150`) report structured features and unobserved signals truthfully:

- **Structured driver features (`DriverCapabilities.features: DriverFeatures`)**:
  replaces the five stage-1 boolean fields (`supports_effort`,
  `supports_interactive_approval`, `native_output_schema`,
  `supports_mcp_injection`, `supports_resume`). Each deprecated boolean stays
  populated with `deprecated_since = "0.2.1"`, its canonical `features.*`
  replacement, and `removal_condition`: after a released Gul version reads
  `features` (`EPIC-033` / `TASK-123`). `DriverFeatures` covers `output_schema`,
  `model_scope`, `effort_scope`, `interactive_approval`, `mcp_injection`,
  `resume`, `non_persistent_history`, `read_roots`, `web_tool_mode`, and
  `workspace_file_deletion`. Populated by `driver-codex-app` (`TASK-110`),
  `driver-agy-acp` (`TASK-113`), `driver-claude-wire` (`TASK-116`),
  `driver-grok-acp` (`TASK-145`/`TASK-146`), and `driver-zcode-app` (`TASK-149`).
- **Session-level capabilities (`DriverSession::session_capabilities() -> SessionCapabilities`)**:
  `driver-codex-app` populates per-turn model/effort/schema scopes,
  `resume: Some(true)`, and `default_effort` captured from `thread/start` /
  `thread/resume` `reasoningEffort`; `driver-agy-acp` (`TASK-113`) populates
  session-scoped model/effort (`SettingScope::Unsupported` if `thought_level` is
  absent from explicit `configOptions`), `PromptValidated` output schema,
  dynamic per-session `resume: Some(true|false)` from
  `agentCapabilities.sessionCapabilities.resume`, advertised `models`/`modes`,
  and `default_effort` from `configOptions`; `driver-claude-wire`
  (`TASK-116`, `TASK-134`) populates session-scoped model/effort, `NativeSessionOnly` output
  schema, `resume: Some(false)` when `non_persistent_history` is active (else `Some(true)`), and launch
  `default_effort`; and `driver-grok-acp` (`TASK-146`) and `driver-zcode-app`
  (`TASK-149`) populate session-scoped model/effort, `PromptValidated` output
  schema, and the `models`, `modes`, and `default_effort` of the session. On
  ZCode, `resume` is `Some(false)` for a session with `config_isolation`.
- **Error classification (`DriverErrorKind`, `DriverError::Classified`, `NormalizedEvent::Error`)**:
  normalizes failures into `auth`, `quota`, `rate_limit`, `invalid_config`,
  `protocol`, `timeout`, `process_exit`, and `provider_error_unknown` while
  preserving `native_code: Option<String>`. Unobserved provider signals map to
  `provider_error_unknown` with `native_code` intact.
- **Exit proof (`DriverSession::close(&self) -> Result<ExitProof, DriverError>`)**:
  returns `ExitProof { pgid, leader_exit, pgid_empty }`. `driver-codex-app`,
  `driver-agy-acp` (`TASK-112`), `driver-claude-wire` (`TASK-115`),
  `driver-grok-acp` (`TASK-145`), and `driver-zcode-app` (`TASK-149`) return
  the proof recorded by `dolgorae-driver-runtime`
  (`SupervisedProcess::shutdown`).
- **Per-turn effort reporting (`TurnAck.effort_applied`, `TurnAccepted.effort_applied`)**:
  when a caller requests per-turn `effort` on a driver whose `effort_scope` is
  `session` or `unsupported` (or whose `TurnAck.effort_applied` is `Some(false)`),
  `dolgorae-core` accepts the turn without failing, returns
  `effort_applied: false` on `TurnAccepted`, and records `requested_effort` and
  `effort_applied` on the durable `turn_started` event.
- **Resume capability gate**: `CoreEngine::resume_session` checks driver, live
  session, and persisted `non_persistent_history` resume support before closing
  a live handle or invoking `AgentDriver::resume_session`, failing with HTTP
  `501` (`DRIVER_UNSUPPORTED`) when resume is unsupported.
- **Session constraints, effective settings, and qualified versions (`TASK-124`, `TASK-125`, `TASK-126`, `TASK-135`, `TASK-127`, `TASK-133`, `TASK-114`, `TASK-134`, `TASK-117`)**:
  `SessionSpec.constraints` and `ResumeSpec.constraints` carry optional
  `SessionConstraints` (`write_scope`, `read_scope`, `read_roots`,
  `network_access`, `non_persistent_history`, `tool_surface`,
  `config_isolation`, `web_search`, each `{value, required}`). `DriverSession::effective_settings()`
  defaults to `EffectiveSettings::default()` (all settings `unverified` and
  `auth_mode.value = "unknown"`, never `null`) so unported drivers stay truthful
  with zero glue; `driver-agy-acp` implements and live-verified (`agy 1.5.25`,
  `TASK-133`/`TASK-114`) the session constraint contract, and
  `driver-claude-wire` implements and live-verified (`claude 2.1.339`,
  `TASK-134`/`TASK-117`/`EPIC-030`) the session constraint contract (billing/cloud env
  scrubbing, pre-creation `claude auth status --json` plus post-creation
  `system/init` `usage_billed` kill-switch with core `effective_settings`
  snapshot persistence on `Error(Auth)`, `TurnCompleted`, `SessionClosed`, and
  `close_session`, `--restricted`/`--tools`/`--add-dir`/`--setting-sources ""`/
  `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`/`--no-session-persistence`, bounded
  pre-turn `mcp_status` polling + `--allowedTools` provider `allow`,
  `read_roots` write-denial, Group 1 `config_isolation` `dolgorae_enforced`
  with post-turn `system/init` leak downgrade while Group 2 stays honestly
  `unverified`, and extended `ToolActivity`).
  `CoreEngine` merges core-owned fields, rejects `usage_billed`
  before session creation returns, enforces required constraints (`501
  DRIVER_UNSUPPORTED`), persists `constraints`, `effective_settings`, and turn
  records in SQLite (`SCHEMA_VERSION = 3` originally added constraints and
  effective settings; `SCHEMA_VERSION = 4` adds turn-record metadata columns;
  `SCHEMA_VERSION = 5` adds `sessions.exit_proof_json` and `session_artifacts`
  ownership tracking; `SCHEMA_VERSION = 6` adds `sessions.instruction_name`
  with backfill from `sessions.role` for inline instruction and role metadata;
  `SCHEMA_VERSION = 7` adds `sessions.mailbox_tool_profile` (backfilling existing
  delegating roots and child sessions to `'full'` and non-delegating roots to
  `'none'`) and `mailbox_messages.{kind, sender_kind, delivered_in_turn_id}`
  (backfilling `sender_kind` from `from_session_id`: `'self'` when matching
  `session_id`, `'actor'` when distinct and non-null, and `'host'` otherwise)),
  and overlays the live session-wide
  `denied_interactions_count` onto `effective_settings.approval_behavior`. Each
  driver advertises `DriverCapabilities.qualified_versions: Vec<String>`
  (`codex-app` lists `["0.172.0"]` after `TASK-127`, `agy-acp` lists
  `["1.5.25"]` after `TASK-114`, `claude-wire` lists `["2.1.339"]` after
  `TASK-117` / `EPIC-030`, `grok-acp` lists `["2.0.21"]` after `TASK-147` /
  `EPIC-038`, and `zcode-app` lists `["0.18.4"]` after `TASK-151` / `EPIC-039`),
  and `dolgorae-driver-runtime` provides shared streaming SHA-256 binary identity,
  constraint validation helpers, and the `test-support` base + constraint
  conformance suite.
