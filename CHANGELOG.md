# Changelog

This file records notable user-facing and maintainer-facing changes to
Dolgorae. Releases receive a version and date only when the repository has
corresponding release authority; historical releases are not inferred from
development commits.

## v0.2.1 - Unreleased

### Added

- Add `GET /v2/sessions/{session_id}/turns/{turn_id}/result`, External Host MCP `dolgorae_turn_result`, CLI `dolgorae session turn-result`, and tracked `/config.template.yaml` (gitignoring `/config.yaml`) while keeping status-only turn routes and `SCHEMA_VERSION = 8` unchanged (`TASK-156`).
- Add `DriverFeatures.caller_mcp_attach_verification` and opt-in `require_mcp_attach_verification` (default `true`, strict boolean) on `POST /v2/sessions` and `dolgorae_session_start` so `agy-acp`, `grok-acp`, and `zcode-app` can forward caller `mcp_servers` at launch with `evidence = "unverified"` while keeping default fail-closed rejection and observed attach failures fail-closed (`TASK-153`).
- Add `docs/protocol/provider-differences.md`, which shows what works on each of the
  five providers, how their behavior differs, and which one to choose.
- Add `driver-zcode-app` (`driver_id = "zcode-app"`, `ADR-005`, `EPIC-039`) as
  the fifth Tier-1 structured CLI driver. It runs the app-server of an installed
  ZCode Desktop (characterized on `zcode 0.18.4`) with the user's Z.AI Individual
  Coding Plan login. It reads that login without changing it, checks the app's code
  signature on every start and resume, and Dolgorae itself keeps the plan key in
  memory only; ZCode's own request log under `~/.zcode` is not covered.
  Sessions support resume, interrupts, approvals, questions, MCP forms, mailbox
  tools, and the shared session constraints, with these limits: `write_scope` and
  `read_roots` need `config_isolation` and a tool surface without the shell and
  subagents; a tool restriction that leaves more than read and search tools also
  needs `config_isolation`, because ZCode asks for no approval of a tool that its
  allowlist names; `read_scope` and `non_persistent_history` cannot be enforced; an
  isolated session cannot be resumed; caller-supplied MCP servers are refused by
  default unless `require_mcp_attach_verification` is `false`;
  read-only sessions have no `Write` or `Edit` tool; and
  prompts that start with `/rewind` or `/fork` are refused, because ZCode would
  change workspace files without asking for approval.
  `qualified_versions` lists `0.18.4` after live verification.
- Add `driver-grok-acp` (`driver_id = "grok-acp"`, `ADR-004`, `EPIC-038`:
  `TASK-144`–`TASK-147`) as Dolgorae v2's fourth Tier-1 structured CLI driver
  targeting unified Grok Build CLI v2.0 (`grok 2.0.21 [unified]`, invoked via
  `grok --permission-mode default agent --no-leader stdio`, superseding legacy
  `cursor-agent`) without modifying `dolgorae-spi`, `dolgorae-core`,
  `dolgorae-api`, or `dolgorae-mcp`: expand `dolgorae-driver-runtime` API-key
  scrubbing with `XAI_API_KEY` and `CURSOR_API_KEY` (7 denied keys total) and
  expand `tools/check_v2_guards.py` to 10 workspace crates plus `grok`
  banned-term scanning; support subscription-only auth checks (`grok whoami
  --format json` + `grok about --json` + `-32000 Auth`), session-scoped model
  and `reasoning_effort` selection, denial-vs-interrupt `stopReason: "cancelled"`
  distinction, caller MCP silent `allow` (`MCPTool` `<server>__<tool>`),
  `AQUARIUM_CONTEXT` forwarding into injected stdio MCP servers, per-turn
  `toolCallId` metadata carry-over for `ToolActivity`, `session/close` +
  `held_by_other_process` retry on `session/resume`, PGID `ExitProof`, and
  truthful `unverified`/fail-closed constraint reporting; register
  `QUALIFIED_VERSIONS = &["2.0.21"]` after isolated live verification; and
  extend shared conformance, `activity_status_parity`, and `cli_e2e` suites to
  all four drivers.
- Derive and expose provider-neutral session `activity_status` (`idle`,
  `working`, `done`, `blocked` with `blocked_kind` in
  `auth | quota | rate_limit | permission | question`, `error`) across
  `dolgorae-core`, HTTP JSON/SSE, `dolgorae-mcp`, and `dolgorae-cli`
  (`EPIC-031`: `TASK-119`, `TASK-120`, `TASK-121`): persist derived activity
  state via an atomic, idempotent SQLite `v7 -> v8` migration
  (`SCHEMA_VERSION = 8`) with strict concurrent blocker precedence
  (`auth > quota > rate_limit > question > permission`), deterministic `done`
  persistence, parent-vs-child delegation isolation, and daemon restart /
  `resume_failed` rollback recovery; include `activity_status` additively on
  `SessionSnapshot` (leaving lifecycle `status` and MCP D11 `context_refs`
  omission unchanged); emit durable cursor-advancing `activity_status_changed`
  events (ordered before `session_closed` on close-from-`working`/`blocked`,
  aligned with `InteractionRecord.session_revision`, and protected by SSE live
  cursor-gap durable catchup); add `dolgorae session activity <session_id>` and
  human-readable `activity=...` output; synchronize OpenAPI, MCP, spec, and
  skill documentation; and verify cross-driver parity across `codex-app`,
  `claude-wire`, and `agy-acp` offline fakes without modifying driver production
  code.
- Reinforce session mailboxes for unattended notes (`TASK-131`) across
  `dolgorae-core`, HTTP API, `dolgorae-mcp`, and `dolgorae-cli`: add
  `MailboxMessageKind` (`message`, `note`, `instruction`, `result`, `alert`),
  `MailboxSenderKind` (`host`, `self`, `actor`), and `MailboxToolProfile`
  (`none`, `self_only`, `full`); frame pending mailbox messages by kind into a
  session's first turn input with atomic rollback only on un-interrupted
  synchronous non-timeout `send_turn` failure (`at-most-once`
  reservation-window claim preservation across timeout, concurrent close/fail,
  daemon shutdown/detach, and resume) and record `delivered_mailbox_message_ids` on `TurnRecord` (plus
  `delivered_in_turn_id` on `MailboxMessage`); support opt-in `mailbox_tools`
  profiles (`none` or `self_only` on non-delegating roots, preserving `full`
  scoped tools on delegating roots and delegated children across start and
  resume, rejecting disallowed combinations with `400 BAD_REQUEST` and missing
  MCP injection or `mcp_bin_path` with `501 DRIVER_UNSUPPORTED`, and enforcing
  `SelfOnly` `403 FORBIDDEN_SCOPE` defense-in-depth in core and `--scoped
  --mailbox-profile self-only` in MCP); report
  `effective_settings.mailbox_output_available` on `SessionSnapshot`; enforce
  per-message byte and per-bucket pending-host / per-sender non-host message
  count limits (`413 PAYLOAD_TOO_LARGE` with `details.limit_kind`); and persist
  the new columns via an atomic, idempotent SQLite `v6 -> v7` migration
  (`SCHEMA_VERSION = 7`).
- Add inline instructions (`InlineInstructions { name, text }`) to session
  creation across `dolgorae-core`, HTTP `POST /v2/sessions`, External Host MCP
  `dolgorae_session_start`, and CLI `session start` (`--instructions-name` and
  `--instructions-text`, required as a pair), reporting `instruction_name` and
  `instruction_sha256` on `SessionSnapshot` (and preserving role-file and plain
  sessions unchanged). Validate instruction names (`[a-zA-Z0-9_-]+`), non-empty
  trimmed text, `<= 64 KiB` size, explicit `driver`, unknown fields, and mutual
  exclusion with `role` (`400 BAD_REQUEST`), enforce ancestor delegation cycle
  detection across role and inline instruction names, deliver inline text on
  both start and resume, and persist `sessions.instruction_name` via an atomic,
  idempotent SQLite `v5 -> v6` migration (`SCHEMA_VERSION = 6`).
- Add session purge (`POST /v2/sessions/{id}/purge`, External Host MCP
  `dolgorae_session_purge`, CLI `session purge`) returning an explicit
  `PurgeSessionResponse` (`403 FORBIDDEN_SCOPE` for scoped actors,
  `409 SNAPSHOT_CONFLICT` for non-closed sessions or parents with unpurged
  children, `404 NOT_FOUND` on missing or repeated purge) that permanently
  deletes session records, events, turns, interactions, mailbox messages, and
  unshared artifact blobs while preserving artifacts referenced by other
  sessions; persist `exit_proof` on closed/failed `SessionSnapshot`s (across
  graceful close, unexpected driver exit, timeout, idempotent re-close, and
  recovered idle close, and on `session_closed` events) via an atomic SQLite
  `v4 -> v5` migration (`exit_proof_json` and `session_artifacts`).
- Expose status-only turn records (`GET /v2/sessions/{id}/turns`,
  `GET /v2/sessions/{id}/turns/{turn_id}`, MCP
  `dolgorae_turn_list`/`dolgorae_turn_get`, CLI `session turns`/`session turn-get`)
  with SQLite `v3 -> v4` migration, per-turn `denied_interactions_count`,
  denial-ended (`completed_after_denial`/`DENIED_INTERACTION`) and core
  non-native `output_schema` enforcement (`OUTPUT_SCHEMA_MISMATCH` failure on
  invalid or missing final answers, preserving session-level schema prompt
  delivery across `PromptValidated`/`Unknown` drivers),
  `effective_settings.output_schema` reporting, and additive `turn_completed`
  event fields (`record_status`, `denied_interactions_count`, optional
  `error_code`/`record_error_message`/`error_details`) preserving legacy
  `status`/`error`.
- Record Aquarium correlation context references (`context_refs`, I5 grammar and
  16-ref / 256-byte / 4,096-byte bounds) on session creation via HTTP JSON body,
  the `Aquarium-Context` HTTP header, External Host MCP `dolgorae_session_start`,
  and `dolgorae session start --context-ref` (with CLI-only ambient
  `AQUARIUM_CONTEXT` merging and server-side delegated child inheritance),
  persisted in indexed SQLite storage (`SCHEMA_VERSION = 2`) and advertised on
  `GET /v2/capabilities`.
- Add indexed `workspace` and `context_ref` filters to `GET /v2/sessions` and
  `dolgorae session list` (`--workspace`, `--context-ref`), supporting deleted
  workspace paths via longest-existing-ancestor canonicalization, while omitting
  `context_refs` from model-facing MCP tool results under D11.
- Export composed `AQUARIUM_CONTEXT` (session and root-session references plus
  a contiguous prefix of up to 14 stored non-Dolgorae references within 4,096
  UTF-8 bytes) to provider subprocesses and injected MCP server entries on
  session start and resume, while scrubbing inherited `AQUARIUM_CONTEXT` and
  `DOLGORAE_ACTOR_TOKEN` on every driver spawn (including probes) and never
  adding `DOLGORAE_*` variables to provider environments.
- Extract shared driver runtime mechanics (`env`, `framing`, `rpc`, `process`,
  `probe`) into `dolgorae-driver-runtime` (subscription-only API-key
  environment scrubbing for `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`,
  `GEMINI_API_KEY`, `GOOGLE_API_KEY`, and `CLAUDE_API_KEY`, a single shared
  background `PGID` reaper thread, and `RecordedExitProof` capture), and port
  `driver-codex-app` to the five-module `ADR-002` layout.
- Implement the revised `dolgorae-spi` and `dolgorae-core` driver contract:
  structured `DriverFeatures` (including `workspace_file_deletion`), dynamic
  `SessionCapabilities`, normalized `DriverErrorKind` classification preserving
  provider `native_code` with `provider_error_unknown` fallback, `ExitProof`
  returned by `DriverSession::close()`, Core session-resume capability gating,
  non-failing `effort_applied` reporting for unapplied per-turn effort, and
  `driver-codex-app` base contract conformance including closing open turns with
  `TurnCompleted(Failed)` before `SessionClosed` on unexpected process exit.
- Add session constraints (`write_scope`, `read_scope`, `network_access`,
  `non_persistent_history`, each `{value, required}`) to HTTP `POST /v2/sessions`
  and External Host MCP `dolgorae_session_start`, the `effective_settings` report
  on `SessionSnapshot` (with `provider_reported`, `dolgorae_enforced`, and
  `unverified` evidence levels, non-nullable `auth_mode`, live session-wide
  `denied_interactions_count`, and streaming SHA-256 `driver_binary` identity
  from `dolgorae-driver-runtime`), and `qualified_versions` on
  `DriverCapabilities` (empty until live qualification). Reject contradictory
  `access`/`write_scope` combinations on creation or resume with `400
  BAD_REQUEST`, unenforceable `required: true` constraints and ephemeral session
  resume with `501 DRIVER_UNSUPPORTED`, and `usage_billed` authentication before
  creation or resume returns (`500 INTERNAL_ERROR`, `details.driver_error_kind =
  "auth"`). Persist constraints, effective settings, and backfilled interaction
  denial flags via an atomic, idempotent SQLite `v2 -> v3` migration
  (`SCHEMA_VERSION = 3`). Wire `driver-codex-app` to call `account/read` before
  every `thread/start` and `thread/resume`, send `config.sandbox_workspace_write`
  (`exclude_slash_tmp`, `exclude_tmpdir_env_var`, `network_access`) and
  `ephemeral: true` when constrained while keeping unconstrained `thread/start`
  parameters unchanged, and read `sandbox` and `thread.ephemeral` from provider
  responses.
- Add launch-time caller-supplied stdio `mcp_servers` to HTTP `POST /v2/sessions`
  and External Host MCP `dolgorae_session_start` (`#[serde(deny_unknown_fields)]`,
  redacted `Debug` on `McpServerInjection`, `400 BAD_REQUEST` on invalid/duplicate
  or reserved `"dolgorae"` names, `403 FORBIDDEN_SCOPE` for scoped actors, and
  `501 DRIVER_UNSUPPORTED` when a driver cannot inject or attach a declared
  server before the first turn), keeping `env` values out of CLI `argv`, SQLite
  tables, events, logs, artifacts, and `SessionSnapshot`. Report attached
  caller-declared servers, tool counts, and `runs_outside_provider_sandbox` in
  `effective_settings.mcp_servers`, add the MCP `allow` approval-bypass rule in
  `dolgorae-spi` (`evaluate_interaction_with_mcp_allow`) and `driver-codex-app`
  (silent auto-accept on approval-only caller-declared and `"dolgorae"` mailbox
  MCP requests with `effective_settings.approval_behavior.value.mcp_allow_enforcer =
  "dolgorae"`), verify post-start attachment via paginated `mcpServerStatus/list`
  (`threadId`) on Codex while preserving unconstrained parity, and fail closed
  on unparseable Codex `webSearch` values and non-classified `skills/list`
  errors.
- Add the `read_roots` session constraint (`{ value: string[], required: bool }`)
  and `effective_settings.read_roots` report across SPI, core, HTTP
  `POST /v2/sessions`, External Host MCP `dolgorae_session_start`, and
  `driver-codex-app` (preserving SQLite `SCHEMA_VERSION = 3` compatibility with
  existing rows). Validate, canonicalize, and deduplicate requested directories
  in `dolgorae-core` before driver spawn (`400 BAD_REQUEST` on empty/whitespace,
  missing, or non-directory paths; `403 FORBIDDEN_SCOPE` when a scoped actor
  escapes its bound workspace via direct path or symlink), fail fast with `501
  DRIVER_UNSUPPORTED` on `required: true` when a driver advertises
  `features.read_roots = false` or cannot enforce attachment (on both session
  creation and resume), report `dolgorae_enforced([])` when omitted or empty
  `[]`, and proceed with `unverified` `read_roots` and `read_scope` on
  `required: false` without altering Codex `thread/start` or `thread/resume`
  parameters.
- Add `tool_surface` (`native_tools` group `none | workspace_files | full` plus
  `allowed_mcp_servers`), two-group `config_isolation`, and `web_search`
  constraints and effective settings reports across SPI, core, HTTP API, MCP
  `dolgorae_session_start`, and `driver-codex-app` (preserving SQLite
  `SCHEMA_VERSION = 3` compatibility with existing rows). Enforce Group 1 only
  (user hooks, plugin/connector tools, user MCP servers) when
  `config_isolation: { value: true, required: true }`, report Group 2
  (loaded `instructionSources`, memory, remaining skills) independently so
  Codex's partial Group 2 isolation does not fail creation, and decouple an
  unremovable `web_search` tool from `tool_surface` and `network_access` when
  `web_search: { value: false, required: false }`. Wire `driver-codex-app` to
  query `mcpServerStatus/list` and best-effort `skills/list` only when
  constrained, merge per-thread `features`, `agents.enabled`, `apps._default`,
  `web_search`, and `mcp_servers` overrides into a single `config` object on
  `thread/start` and `thread/resume`, keep unconstrained requests unchanged,
  exclude Dolgorae's auto-injected internal `"dolgorae"` mailbox server from
  `allowed_mcp_servers` filtering, keep caller-declared MCP attachments from
  downgrading `tool_surface`, and fail closed to `unverified` on MCP listing
  RPC errors or 16-page truncation or `native_tools: none` under
  `workspace_write`.
- Extend `NormalizedEvent::ToolActivity` in `dolgorae-spi` and durable
  `tool_activity` events in `dolgorae-core` with additive tolerant-reader fields
  (`mcp_server`, `paths_read`, `paths_written`, `query`, `urls`, `outcome`,
  `timestamp`, and `denied`) while preserving all existing fields and SQLite
  `SCHEMA_VERSION = 3`. Persist a durable `tool_activity` record with
  `outcome: "denied"` and non-secret `denied` request details whenever an
  interaction is denied by a driver or external host (updating session revision
  and cursor stamps atomically in the same transaction without leaking user
  answers, MCP secrets, file diffs, or raw unsupported payloads). Update
  `driver-codex-app` to populate the extended fields across `commandExecution`
  (`commandActions` read/list/search paths and queries), `fileChange`
  (`paths_written` including `move_path`), `mcpToolCall` (`mcp_server`),
  `webSearch` (`search`, `openPage`, `findInPage`, and deduplicated result
  URLs), `imageView`, and `declined` items.
- Extend the shared `dolgorae-driver-runtime` conformance suite (`test-support`)
  with 8 provider-neutral session-constraint scenarios (`11`–`18`) and matching
  negative-control tests covering effective settings, binary identity,
  subscription-only auth, write/network/ephemeral constraints, tool surface,
  two-group config isolation, three-way `web_search` decoupling, `read_roots`,
  caller MCP attachment + silent `allow` + secret redaction, extended
  `ToolActivity`, and the unattended workspace-editing contract. Align
  `driver-codex-app` with live `codex-cli 0.172.0` (`config/read` user MCP
  discovery avoiding invalid-transport failures on bundled plugin/app entries,
  restricted-surface plugin/app disabling, `initialize.userAgent` version
  normalization matching `probe()`, and `WebToolMode::SearchAndFetch`), verify
  all constraint dimensions and an unattended workspace-editing session live in
  isolated temporary directories (`DOLGORAE_LIVE_SMOKE=1`), and register
  `"0.172.0"` in `driver-codex-app` `QUALIFIED_VERSIONS`.
- Port `driver-agy-acp` onto `dolgorae-driver-runtime` in the five-module
  `ADR-002` layout, adding subscription-only API-key environment scrubbing,
  `SupervisedProcess` `ExitProof` capture with concurrent/idempotent `close()`
  and shared background `PGID` reaping, and streaming SHA-256 `driver_binary`
  identity reporting while preserving Stage-1 ACP conformance behavior and
  adopting shared runtime framing and error diagnostics.
- Conform `driver-agy-acp` to the base driver contract: align default fake
  behavior with observed `agy 1.5.20` frames (plus `usage_update` on first
  prompt), populate structured `DriverFeatures` and dynamic per-session
  `SessionCapabilities` (including agent-advertised per-session `resume`,
  `models`, `modes`, and `default_effort`), restore persistent `thought_level`
  effort across turns when subsequent turns omit `effort`, classify RPC and
  streaming errors into `DriverErrorKind` preserving `native_code`, gate
  `TurnStarted` on confirmed submission delivery without synchronous
  rejection, cancel pending permissions on interrupt and completion, extract
  unstreamed final answers from `session/prompt` responses (and non-chunk
  `agent_message` updates) while reporting denied zero-output turns as
  `Completed`, and pass all 10 shared `dolgorae-driver-runtime` base
  conformance scenarios plus negative controls.
- Add the session constraint contract to `driver-agy-acp` while preserving
  unconstrained legacy launch arguments, session parameters, and default mode
  under workspace-write sessions: ephemeral `0700` `--gemini-dir` plus
  `--include-default-customizations=false` configuration isolation (intended to
  close `DF-V2-002`, cleaned up via RAII guard on close, drop, spawn failure,
  cancellation, and handshake error, and reported `unverified` until live CLI
  verification), pre-creation subscription-only authentication checks via
  `_meta.antigravity.tier` (failing immediately on any `usage_billed` signal,
  reporting `unknown`/`unverified` when missing or conflicting, and stripping
  `GOOGLE_GENAI_USE_VERTEXAI` on all spawns including `probe()`), `--add-dir`
  `read_roots` wiring with driver-side `FileChangeApproval` write denial across
  all approval policies (including symlinks, `..`, non-existent targets, and
  dangling symlinks; reported `{ value: null, evidence: "unverified" }` with
  `features.read_roots = false` until live CLI verification of
  `invoke_subagent` and `--sandbox`), driver-side `tool_surface` prompt denials
  (all non-MCP native prompts under `none` — while still reporting
  prompt-free workspace/`--add-dir` `read`, `search_web`, and
  `invoke_subagent` in `remaining_native_tools` — and `execute` under
  `workspace_files`) across all policies, provider-sourced `mcpServers`
  attachment reporting, non-lifecycle RPC attach error mapping, and silent
  `allow_once` approval bypass for declared and internal mailbox MCP calls
  (ignoring model-controlled `rawInput`/`args`, subject to the documented
  flat-prefix ambient collision residual in `specs` §13.6, and keeping
  `supports_caller_mcp_attach_verification() == false` so `CoreEngine` continues
  failing caller `mcp_servers` pre-spawn with `501 DRIVER_UNSUPPORTED` by
  default (unless `require_mcp_attach_verification` is `false`, `TASK-153`)
  until live verification), truthful `unverified` reporting for unverified
  write/read/network/ephemeral/surface/isolation boundaries and unremovable
  `search_web` decoupling, extended `ToolActivity` fields, and shared constraint
  conformance suite coverage (scenarios `11`–`18` and negative controls,
  honoring Agy's currently unverified capability flags).
- Qualify `agy 1.5.25` in `driver-agy-acp` (`QUALIFIED_VERSIONS = &["1.5.25"]`)
  after authorized opt-in live verification (`live_agy_acp_smoke` across
  `probe`, turn, interactive approval, interrupt, and resume plus
  `tests/live_agy_constraints.rs` covering `driver_binary` parity, `ReadOnly`
  and `DF-V2-002` isolation/hooks, `--sandbox` `/tmp`/`$TMPDIR`/network
  boundaries, `read_roots`, `invoke_subagent` parent-ACP permission
  propagation, unattended workspace editing with strict raw prompt-validated
  `output_schema`, caller MCP silent `allow_once`, and `search_web` activity):
  set child `current_dir(&spec.workspace)` (absolutizing multi-component
  relative binary paths in `dolgorae-driver-runtime` and adding `cwd` context
  to spawn errors) to prevent daemon-CWD `AGENTS.md` leakage, canonicalize
  `workspace`, `--add-dir` paths, and `FileChangeApproval` target paths via
  `canonicalize_longest_ancestor` / shared `canonicalize_interaction_paths` in
  `dolgorae-driver-runtime` so symlinked workspaces (such as macOS `/var ->
  /private/var`) auto-approve in-workspace edits under `auto_approve_scoped`,
  align `initialize.agentInfo.version` with plain semver `agy --version`
  (`"1.5.25"`), classify ACP `-32000: Authentication required` (excluding MCP
  errors) as `DriverErrorKind::Auth`, add single-retry unisolated fallback for
  `config_isolation: { value: true, required: false }` on `-32000 Auth`
  (keeping `required: true` fail-closed), calibrate `fake_agy_acp.py` to
  `1.5.25`, and document all live-confirmed `agy 1.5.25` limitations and
  `DF-V2-008` residuals honestly (`--gemini-dir` file-backed OAuth `-32000`
  limitation, unverified saved user permission grants, workspace
  `.agents/hooks.json`, `--sandbox` `/tmp`/`$TMPDIR` writes, status-less
  `session/new` MCP attach, and flat `mcp_<server>_<tool>` naming).
- Port `driver-claude-wire` onto `dolgorae-driver-runtime` in the five-module
  `ADR-002` layout, adding subscription-only API-key environment scrubbing,
  `SupervisedProcess` `ExitProof` capture with concurrent/idempotent `close()`
  and shared background `PGID` reaping, bounded NDJSON framing and `StderrTail`
  diagnostics, and streaming SHA-256 `driver_binary` identity reporting (with
  `probe_version` fallback when launching without prior `probe()`) while
  preserving Stage-1 `stream-json` behavior.
- Conform `driver-claude-wire` and `dolgorae-core` to the base driver contract:
  align `fake_claude.py` with observed `claude 2.1.332` behavior (strict argv
  validation rejecting unknown flags and `-p --output-format stream-json`
  without `--verbose`, default `on_first_turn` `system/init` timing and fields,
  `can_use_tool` `request_id`/`updatedInput` validation, `--json-schema`-gated
  `structured_output`, `error_during_execution` interrupt results, and
  `set_model`/`set_permission_mode`/`mcp_status`/`auth status --json` hooks),
  populate structured `DriverFeatures` (`OutputSchemaSupport::NativeSessionOnly`,
  session-scoped model/effort, `WebToolMode::SearchOnly`) and
  `SessionCapabilities`, enforce the Section 9 `output_schema_override` rule
  across both `dolgorae-core` (`400 BAD_REQUEST` on bound-session conflict
  before turn reservation and Core JSON Schema validation on unbound sessions)
  and `driver-claude-wire` (`InvalidConfig` on conflict and prompt-validated
  guidance when unbound), report per-turn effort as `effort_applied: Some(false)`
  without failing, extend `can_use_tool` interactions (`CommandApproval`,
  canonicalized `FileChangeApproval`, `McpElicitation`, `UserQuestion`,
  `PermissionRequest`), enforce single-active-turn, failed-submission,
  process-exit and fatal-framing ordering (`TurnCompleted(Failed)` before
  `SessionClosed`), pre-init EOF `ProcessExited` classification with
  `stderr_tail`, guarded `error_during_execution` interrupt mapping,
  denial-completed turns, and `DriverErrorKind` classification preserving
  `native_code`, and pass all 10 shared `dolgorae-driver-runtime` base
  conformance scenarios plus negative controls.
- Implement the `EPIC-034` session constraint contract in `driver-claude-wire`
  and post-creation `effective_settings` snapshot persistence in `dolgorae-core`:
  scrub Claude billing/cloud override environment variables
  (`ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX`,
  `CLAUDE_CODE_USE_FOUNDRY`) alongside the five shared API-key variables across
  probe, `claude auth status --json`, start, and resume spawns; enforce
  subscription-only auth pre-creation via `claude auth status --json` and add a
  post-creation `system/init` `usage_billed` kill-switch that updates live
  `effective_settings`, refuses further turns, emits `Error(Auth)` →
  `TurnCompleted(Failed)` → `SessionClosed`, and persists live
  `effective_settings` updates via `Store::update_session_effective_settings`
  on `Error(Auth)`, `TurnCompleted`, `SessionClosed`, and `close_session`
  (`SCHEMA_VERSION = 3` unchanged); preserve legacy unconstrained launch argv while mapping
  constrained sessions to `--restricted`, `--setting-sources ""`,
  `--no-session-persistence` (`session_capabilities.resume = false`),
  `--add-dir` (`read_roots` with driver-side `FileChangeApproval` write denial
  across all approval policies), `--tools`, `--allowedTools mcp__<server>__*`
  (`mcp_allow_enforcer: provider` plus silent fallback excluding undeclared
  ambient MCPs and form/URL elicitations), and `--disallowedTools`; flip
  `supports_caller_mcp_attach_verification()` to `true` with pre-turn
  `mcp_status` verification and full child/temp-dir cleanup on failure; report
  unobserved pre-live `config_isolation` hosted connectors/auto-memory honestly
  as `unverified` and keep 3-way `web_search` decoupling; populate extended
  `ToolActivity` fields (`mcp_server`, `paths_read`, `paths_written`, `query`,
  deduplicated `urls`, `outcome: Denied` vs `Failed`); and pass all 8 shared
  constraint conformance scenarios (`11`–`18`), negative controls, and dedicated
  Claude constraint tests.
- Qualify `claude 2.1.339` in `driver-claude-wire` (`QUALIFIED_VERSIONS =
  &["2.1.339"]`, promoted from `2.1.337` after CLI upgrade and re-verification)
  after authorized opt-in live verification plus full-stack `dolgorae serve` /
  CLI / `dolgorae mcp` manual E2E verification
  (`live_claude_smoke_opt_in` covering `probe()`, turn, interactive
  `FileChangeApproval` with `updatedInput`, `interrupt_turn()`, real
  `ExitProof`, and `resume_session()` recall plus
  `tests/live_claude_constraints.rs` `live_claude_01`–`live_claude_05` covering
  binary identity parity, poisoned billing-env scrubbing,
  `--no-session-persistence` resume rejection, `--restricted` `/tmp`/outside
  confinement, `--setting-sources ""` + `--strict-mcp-config` +
  `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` isolation, `read_roots` write-denial,
  unattended workspace editing with native `output_schema`, pre-turn
  `mcp_status` + provider-enforced `--allowedTools` silent allow + missing MCP
  binary rejection, and `WebSearch` URL extraction with `WebFetch` absent):
  add bounded pre-turn `mcp_status` polling past `"pending"`, promote
  `config_isolation` Group 1 to `dolgorae_enforced` with post-turn
  `system/init` plugin/connector/MCP leak reconciliation while keeping Group 2
  honestly `unverified` (actively disabling `CLAUDE.md`/`AGENTS.md`, skills,
  and auto-memory via `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`), scope isolated
  `claude auth status --json` cwd to the private `0700` temp dir without
  workspace settings, align
  `fake_claude.py` to `2.1.339-fake`, and complete the three-provider
  constraint and `unverified` support matrix in `docs/protocol/drivers-v2.md`.

### Changed

- Implement smart async-MCP defaults, MCP `SessionSnapshot.context_refs` parity, and non-secret observed JSON Schema bounds diagnostics (`TASK-165`, `EPIC-042`, `ADR-006` Decisions 3 & 4): change `CreateSessionRequest.require_mcp_attach_verification` to `Option<bool>` (`skip_serializing_if = "Option::is_none"`, OpenAPI `type: [boolean, "null"]`, MCP `type: ["boolean", "null"]`, removing `default_true` and `opt_strict_bool`) so omitted/`null` resolves to the selected driver's `caller_mcp_attach_verification` capability (`true` on `codex-app`/`claude-wire`; `false` with `effective_settings.mcp_servers.evidence = "unverified"` on `agy-acp`/`grok-acp`/`zcode-app`) while explicit `true` still fails `501` on async-MCP drivers, explicit `false` still runs native attach verification on sync drivers, and non-boolean non-`null` values fail `400 BAD_REQUEST`; remove `snapshot_to_mcp_val` and `wait_response_to_mcp_val` so all 8 External Host and Scoped Actor MCP session/wait tools return full `SessionSnapshot.context_refs` with 1:1 HTTP/CLI parity (disclosing that Scoped Actor MCP results include `context_refs` in `content[].text` and may be forwarded by provider CLIs to their model API, while keeping `dolgorae_turn_result` omitting `context_refs` and keeping `D13` ambient `AQUARIUM_CONTEXT` isolation untouched); and include observed Unicode scalar lengths, array/object counts, exact `serde_json::Number` values (preserving precision beyond `2^53`), and `oneOf` match counts in `dolgorae-core/src/schema.rs` diagnostics without echoing raw string contents.
- Harden `driver-zcode-app` diagnostics, caching, Keychain boundary, `0.18.x` patch compatibility, and slash-command guards (`TASK-164`, `ADR-006` Decision 2): replace `discard_stderr` with bounded newline-framed `stderr` tail capture (`<= 64 KiB` lines / `<= 8 KiB` tail, discarding oversized or invalid UTF-8 lines whole) scrubbed against active/dropped `PlanKey` values (and JSON-escaped forms), `DOLGORAE_ACTOR_TOKEN`, and multi-line/JSON-escaped `spec.mcp_servers[*].env` values while keeping `decrypt.rs` strictly fixed-text allowlisted; replace `WITHHELD` / `CODE_FIELDS` overwriting with a deduplicated zeroizing rolling history of up to `8` dropped `PlanKey` values (failing closed with `Auth` / `credential_rotation_limit` past 8 distinct rejected keys); cache content-hashed `BundleFingerprint` `codesign` passes in memory across `probe()`, `start_session()`, `resume_session()`, and `resolve_again()` with live SHA-256 revalidation (including `keyring.darwin-arm64.node` and reusing `zcode.cjs` digest); refuse `enc:v2:os:` Keychain decryption inside `CredentialSource::read_key()` on every resolution whenever `DOLGORAE_ZCODE_BIN` is set (`Auth` / `override_keychain_disallowed`, no bypass env var); accept strict 3-part SemVer `0.18.x (>= 0.18.4, < 0.19.0)` for `ToolList::Deny` with a secondary `toolCount` check strictly on enforced isolated empty-MCP sessions; and scope `/rewind` and `/fork` refusal to write- or `read_roots`-constrained sessions (`read_only`, `write_scope`, or non-empty canonical `read_roots`), skipping `output_schema` prefixing on `/compact`, `/rewind`, and `/fork`.
- Scope child-process environment scrubbing to each driver's own auth and endpoint override variables (`TASK-163`, `ADR-006` Decision 1) while preserving foreign provider API keys and runtime variables (`NODE_OPTIONS`, `VERCEL_OIDC_TOKEN`, `AI_GATEWAY_API_KEY`) for child workspace commands: delete `DENIED_API_KEY_ENV_VARS`, `is_denied_api_key_env`, and `ChildEnvPolicy::apply_to_std` from `dolgorae-driver-runtime` (adding `ChildEnvPolicy::deny_keys`), retire the `CLAUDE_API_KEY` exemption from `tools/check_v2_guards.py`, apply per-driver denylists across `probe()`, pre-session auth helpers, `start_session()`, and `resume_session()` in all five drivers (`codex-app` switching `probe()` to `probe_binary`; `claude-wire` expanding `CLAUDE_ENV_DENYLIST` to 6 keys; `agy-acp` stripping `GEMINI_API_KEY`/`GOOGLE_API_KEY`/`GOOGLE_GENAI_USE_VERTEXAI`; `grok-acp` stripping `XAI_API_KEY`/`CURSOR_API_KEY`; `zcode-app` narrowing scrubbing to `ZCODE_*`, `ZAI_*` variables containing `_OAUTH_` or ending in `_BASE_URL` (covering `ZAI_OAUTH_ORIGIN` and `ZAI_PRODUCTION_OAUTH_*`), and `BIGMODEL_*` ending in `_BASE_URL` while keeping `decrypt.rs` on `env_clear()`), and parameterize Conformance Scenario 02 with `denied_env_vars()` / `preserved_env_vars()`.
- Relax `expected_session_revision` on interaction answers to an optional, deprecated `Option<u64>` (omitted/`null` -> `None`, integer checked within `[stored_interaction_rev, session.snapshot.revision]`, non-`u64` -> `400 BAD_REQUEST`) across HTTP, MCP, and CLI while keeping `expected_interaction_revision`, `session_generation`, `turn_id`, and `AutoApproveScoped` strict (`TASK-155`, `DF-V2-006`).
- Enforce defensive mailbox and resume bounds across sessions (`TASK-131`): reject per-message bodies above `1 MiB` (`1,048,576` bytes), undelivered External Host pending mailboxes above `256` messages (`delivered_in_turn_id IS NULL`; post-Turn-1 host messages stay bounded within `256` per session), and per-sender non-host (`self` or individual peer/child `actor`) mailboxes above `256` messages with `413 PAYLOAD_TOO_LARGE` (`details.limit_kind`), reject External Host `POST /v2/sessions/{id}/mailbox` requests whose `from_session_id` equals `session_id` (`400 BAD_REQUEST`), and reject unknown fields on `POST /v2/sessions/{id}/resume` (`400 BAD_REQUEST`).
- Raise physical production line budgets in `ADR-002` Amendment 4
  (`dolgorae-driver-runtime <= 2,000`, each `driver-* <= 2,200`, keeping the
  core group at `<= 22,000` and `dolgorae-spi` strictly pure) in
  `tools/check_v2_guards.py` and architecture documentation.
- Return HTTP `501` (`DRIVER_UNSUPPORTED`) instead of `400` (`BAD_REQUEST`) for
  unsupported driver operations (`DriverError::Unsupported`), including
  `POST /v2/sessions` and `POST /v2/sessions/{session_id}/resume`.
- Preserve classified `timeout` metadata (`details.driver_error_kind = "timeout"`)
  on timed-out turn submissions (`specs` §11.2 #3) and reconcile them
  atomically per session generation (marking a started turn `failed` on
  post-start timeout or failing the session without fabricating `turn_completed`
  on ambiguous timeout).
- Deprecate the five stage-1 `DriverCapabilities` boolean fields
  (`supports_effort`, `supports_interactive_approval`, `native_output_schema`,
  `supports_mcp_injection`, and `supports_resume`) in favor of
  `DriverCapabilities.features`; they remain populated and are eligible for
  removal in `EPIC-033` (`TASK-123`) after a released Gul version reads
  `features`.

### Fixed

- Poll past transient macOS zombie `EPERM` (`PgidEmptyStatus::Unknown`) during `PGID` teardown within a `300 ms` settle window in `dolgorae-driver-runtime` (`TASK-154`, resolving `DF-V2-010`).

## v0.2.0 - 2026-11-28

### Added

- Support multi-provider local actor runtimes across Codex (`codex-app`),
  Claude Code (`claude-wire`), and Antigravity (`agy-acp`) behind one unified control layer.
- Load workspace and user Markdown/YAML Roles with driver, model, effort, access,
  approval policy, and optional JSON Schema output contracts.
- Serve the local Unix domain socket HTTP/1.1 JSON and SSE v2 API with
  `LOCAL_PEERCRED` peer checks, monotonic cursors/revisions, and `refresh_required` gap signaling.
- Provide dual-mode stdio MCP servers for external hosts and scoped child actors
  with depth/cycle isolation, hashed actor tokens, root-tree mailboxes, and `wait_sessions`.
- Store large payloads in a streaming SHA-256 content-addressed artifact store
  with `256 KiB` inline thresholds, `64 MiB` limits, and lossless UTF-8 MCP pagination.
- Persist active sessions across `dolgorae serve` restarts by detaching running
  actors to resumable `idle` state and reattaching native CLI conversations on resume.
- Coordinate concurrent workspace edits with optional single-writer leases
  supporting atomic transfer and automatic release on close or shutdown.

### Changed

- Replace the v0.1 gRPC/Protobuf daemon with a clean-break Rust 2024 multi-provider
  actor engine while keeping native conversation storage in each Tier-1 CLI runtime.
- Enforce interactive approval wiring and a shared `ReadOnly` safety floor across
  all Tier-1 drivers without passing secrets on subprocess command lines.
- Simplify the build and verification toolchain to Rust 1.97.1 and Python 3
  standard library only (`make test`).
- Rewrite the optional `use-dolgorae` skill and CLI surface for v2 (adding
  `api_version` to `version --json`); reinstall the skill from v0.2.0 to update.

### Removed

- Remove the v0.1 Codex-only gRPC public-v1 gateway, Protobuf/Buf generation
  pipeline, and Go consumer contract (archived on branch `legacy/v0.1.4`).
- Remove v0.1 CLI subcommands (`workspace inspect`, `profile`, `run`, `review`,
  `engagement`) and v0.1 state migration shims; pinned consumers stay on `legacy/v0.1.4`.

## v0.1.3 - 2026-10-01

### Added

- Serve the 27-method public-v1 provider API over a protected same-user Unix socket,
  with bounded subscriptions and durable Machine CLI/gRPC observations.
- Add immutable Specialist Roles and policy snapshots, create-exclusive policy
  installation, and atomic Orchestrated Session bootstrap.
- Connect trusted Run-bound Primary calls to managed Specialist provisioning,
  durable approval routing, generation fencing, and deterministic idle reuse.
- Dispatch accepted Specialist tasks with immutable artifact context, exact replay,
  busy rejection, and fail-closed Writer and uncertain-dispatch boundaries.
- Add acceptance-anchored deadlines, bounded `any`/`all` waits, and cancellation
  that remains `interrupt_requested` until terminal Turn proof.
- Publish verified Primary-owned Specialist results with exact redelivery and
  bounded UTF-8 artifact pages without exposing child Controller authority.
- Expose complete Controller-authorized Run timelines with accepted prompts,
  safe image metadata, large-input artifacts, interactions, and exact replay.
- Expose coherent Orchestrated Session snapshots and captured-head result
  discovery that survives private collection and gateway restart.
- Close complete Orchestrated Sessions through one durable operation, fencing new
  work and preserving close correlation, restart recovery, and unknown outcomes.
- Freeze `dolgorae.gul-consumer/v1` generated clients, descriptor baselines, and
  schema digests while preserving pre-extension public-v1 consumers.
- Add task-aware Specialist Review v3 with immutable accepted briefs, inline
  context, ordered criteria, and criterion-complete results alongside legacy v1/v2.
- Retain one-shot review references for read-only inspection and authorized cleanup
  after CLI loss, retiring only explicitly owned temporary servers.
- Package `use-dolgorae` with local checked schemas, examples, and operating
  guidance; reinstall from v0.1.3 to update the optional skill.
- Add identity-verified orphan inspection and cleanup for detached processes
  owned by explicitly selected retired homes.
- Provide opt-in compatibility, provider, and independent-review acceptance
  campaigns alongside isolated default E2E coverage.

### Changed

- Require Codex 0.158.0 or newer for Profile runtimes and pin its schema bundles;
  report the qualified minimum as `tested` and newer compatible versions as `unverified`.
- Bind endpoint overrides to launch state, verify protected socket rendezvous,
  guard Profile reset, and retain completed-only history-copying forks.
- Honor explicit one-shot Profile model and reasoning effort without substitution;
  omitted settings use `gpt-6-sol` and `high`.
- Require public `CloseRun` for Orchestrated roots; Machine CLI `run close`
  refuses them.
- Keep accepted review results and safe structured-output diagnostics stable
  across exact retry, restart, await, and collection.
- Bound transient result-capture recovery by the durable task deadline and
  restrict ledger fallback to quiescent restart recovery.
- Require Go 1.26.6 and Buf 1.69.0 for repository validation alongside Rust 1.97.1
  and the documented Python validation dependencies.

- Update Aquarium Procedures with explicit review-route evidence and separate
  implementation, commit, and publication approvals.

### Fixed

- Reject native Codex `--profile` launch arguments before Profile registration
  because the qualified app-server does not support them.
- Accept native absolute file-change and move paths within the canonical
  workspace while refusing paths that escape it.
- Report durable policy epochs and thread generations in Run snapshots; resume
  retained threads after idle-worker loss and retire absent-generation Writer
  authority before starting a successor.
- Complete prepared write admissions after a definite `WRITER_BUSY` refusal.
- Reject duplicate Broker approval JSON members and fresh Primary Turns after
  Session close begins; preserve the checked close error and exact replay.
- Record Reviewer readiness before the first Turn and retain resolved v3
  execution metadata in capture failures.
- Align Specialist Policy v2 success and rejection details with the checked
  machine contracts.
- Keep resumed Run snapshots available by rebinding the retained thread and
  policy to the current native server before reporting idle, without submitting a Turn.
- Reuse compatible Profile servers after Codex updates runtime trust settings.
- Retain `RUN_MANIFEST_INVALID` as a checked one-shot failure across inspection
  and exact retry, with exit status 5.
- Allow External Specialists to be released before their first task. Retire
  closed Workers and global Profile membership on release or abort so Profile
  servers can stop normally; preserve terminal ledger seals when interrupting
  stale closed attachments.
- Expire overdue accepted Specialist tasks before dispatch, preserving their
  acceptance across restart and avoiding Writer handoff or Turn submission.
- Keep streaming ledger schedulers within their commit groups and wait for
  publisher Writer locks to be released before reopening.
- Finish unpublished server cleanup after its child exits, including when its
  process group disappears during the ownership census.
- Reduce debug-build executable verification cost while preserving fresh
  SHA-256 integrity checks.

## v0.1.2 - 2026-09-08

### Added

- User-global Codex Profiles with explicit per-Run selection, immutable Run
  bindings, cross-workspace server membership, and fail-closed legacy-home
  detection.
- Reusable externally planned Specialist Engagements with multiple durable
  members, sequential tasks, reconnect-safe idempotency, result redelivery,
  isolated-change artifacts, and Writer-authorized canonical work.
- Added the optional source-distributed `use-dolgorae` agent skill for
  capability-aware workspace, profile, immutable-target, and one-shot review
  workflows.
- Durable per-worktree writer authority, explicit access transitions, write
  continuations, and safe cross-profile handoff.
- Reconnectable Controller-authorized command, file-change, and user-input
  interactions.
- Conservative pause, resume, close, and terminal cleanup for persistent runs.
- Outcome-unknown reconciliation and provenance-preserving run forks with an
  explicit fresh escape.

### Changed

- Release the Operator lock explicitly after fork inheritance and retry interrupted
  lock operations without misclassifying contention.
- Bound global Profile home and registry reads before rejecting oversized files.
- Bound membership replay reads and stream journal checksums without changing
  membership limits or persisted hashes.
- Reject null or mixed-version Profile fields and missing required fields in
  immutable Agent Configuration snapshots.
- Align External Specialist v2 error projections with the Machine error contract,
  including missing global Profiles and unsupported home generations.
- Reject insecure existing server locks before Profile membership or lifecycle
  operations without changing their permissions.
- Workspace initialization is account-neutral, Profile commands no longer
  accept workspace scope, and both Specialist entry paths use the selected
  global Profile through versioned machine-readable contracts.
- Changed `version`, `--version`, and `-V` to compact `dolgorae v<version>`
  output and added exact two-field JSON through `version --json`.
- Run and profile recovery now require four-verdict Darwin process identity
  before cleanup or live-socket repair.
- Writer transitions now fail closed after uncertain worker outcomes, orphaned
  dedicated servers are retired only after identity-proven worker absence, and
  interaction-response receipts survive worker restart.
- Writer recovery now preserves known pre-effect state and releases closed
  engagement Writers without respawning workers.
- External Specialist facade failures now conform to the checked error-result
  contract.
- Immutable worktree-target capture now rejects symlinks in every path
  component and bounds Git object output before buffering it.

### Fixed

- Reject changed live worker executables and restore missing control sockets;
  persist explicit recovery requirements when safe restoration fails.
- Preserve interaction quarantine and terminal staleness, and durably accept
  pinned Codex file-change approvals.
- Report current Writer activity and destination server epochs, preserve
  handoff-cancellation retries, and stabilize write-continuation retries while
  requiring evidence for access-transition failure reasons.
- Reject insecure Profile state and membership authority files, including
  dangling symlinks, and refuse logged-out Profiles that require authentication.
- Align immutable review-target failures with the checked machine error contract.
- Reject FIFO files during worktree capture without blocking.
- Reject unterminated membership journals before reading or appending authority.

- Reject duplicate Profile and environment keys before reading or changing the global registry.
- Reject inconsistent membership history before Profile lifecycle operations or membership updates.
- Validate workspace compatibility before creating global home state during initialization.

## v0.1.1 - 2026-08-31

### Changed

- Moved all per-user configuration and mutable authority to the fixed
  `~/.dolgorae` root.

## v0.1.0 - 2026-08-30

### Added

- Established portable Git and explicit non-Git workspaces with durable local
  identity, permission-safe state, and machine-readable command envelopes.
- Added persistent Codex app-server profiles, worker and controller authority,
  durable Run lifecycle commands, reconnectable event history, recovery, and
  audit records.
- Added isolated one-shot specialist review with bounded structured findings
  and explicit failure, timeout, and settlement behavior.
- Added immutable workspace, staged, dirty, HEAD, commit, and range review
  targets with safety checks, source-drift detection, and idempotent settlement.

### Changed

- Migrated canonical documentation into explicit single-scope role directories
  and established the missing implementation, operations, TODO, and deferred
  feedback owners.
