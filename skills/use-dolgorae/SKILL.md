---
name: use-dolgorae
description: "Use Dolgorae v2 safely through its local CLI, UDS HTTP/1.1 JSON+SSE daemon (`dolgorae serve`), or stdio MCP server (`dolgorae mcp`) when explicitly asked to inspect, configure, operate, diagnose, or recover Dolgorae state. Ground every action in the exact binary and advertised runtime capabilities; do not activate for generic code review or merely because a repository contains Dolgorae files."
---

# Use Dolgorae (v2)

Dolgorae v2 is a local, multi-provider, durable agent actor control layer
supporting Tier-1 structured CLI drivers (`codex-app`, `claude-wire`,
`agy-acp`, `grok-acp`, `zcode-app`).

> **Legacy v0.1.4 notice**: The prior Codex-only gRPC v0.1.4 CLI and protocol
> moved to branch `legacy/v0.1.4` (`b083146`). Do not invoke removed v0.1.4
> subcommands (`workspace inspect`, `profile`, `run`, `review`, `engagement`)
> against a v2 binary.

## Current Stage Status

Dolgorae v2 Stage 1 (`EPIC-025`: `TASK-099` through `TASK-103`) and Stage 2 Gul
migration (`EPIC-026`: `TASK-104`) completed across the original 8 crates; the
workspace expanded to 9 crates in `TASK-108` by adding the shared
`dolgorae-driver-runtime` crate, to 10 crates in `EPIC-038` by adding
`driver-grok-acp` (unified Grok Build CLI v2.0, superseding legacy
`cursor-agent`), and to 11 crates in `TASK-149` by adding `driver-zcode-app`.
`dolgorae serve` (independent UDS HTTP/1.1 JSON+SSE daemon with
`LOCAL_PEERCRED` auth; fixed `~/.dolgorae` default home, with explicit
`--home`/`--socket` selecting a separate same-user instance), `dolgorae mcp
[--scoped [--mailbox-profile full|self-only]]` (External Host 19-tool mode
including `dolgorae_turn_list` / `dolgorae_turn_get` / `dolgorae_turn_result`
and `dolgorae_session_purge`, Scoped Actor 7-tool `full` mode, and 2-tool
`self-only` mailbox mode), and human-readable or `--json` CLI subcommands
(`version`, `driver list|doctor` with top-level `drivers` alias for `driver
list`, `role list|show`, `session ...` including `activity`, `turns` / `turn-get`
/ `turn-result <session_id> <turn_id>` backed by
`GET /v2/sessions/{id}/turns/{turn_id}/result`,
`purge`, additive `activity_status` on snapshots and durable
`activity_status_changed` SSE/timeline events, persisted `exit_proof` on
`get`/`close`, paired
`--instructions-name`/`--instructions-text` inline instructions with
`instruction_name`/`instruction_sha256` on snapshots, `--mailbox-tools`
opt-in profile with `effective_settings.mailbox_output_available`, typed
`mailbox-send --kind` with sender attribution and first-turn framed delivery,
`--context-ref` creation refs, and `--workspace` / `--context-ref` list
filters, `workspace lease|transfer|release`, `artifact read`) are
implemented. Only `dolgorae session start` reads ambient
`AQUARIUM_CONTEXT` (merging explicit `--context-ref` values first);
`dolgorae serve` and `dolgorae mcp` never read it (`ADR-003` `D13`). All 8
External Host and Scoped Actor MCP `SessionSnapshot`/wait tools return full
`context_refs` with 1:1 HTTP/CLI parity (`TASK-165`, `ADR-006` Decision 4,
amending `ADR-003` `D11`/`R3-17`); note that Scoped Actor MCP tool results
returned to a provider CLI include `context_refs` in `content[].text` and may
be forwarded by that provider CLI to its model API. `dolgorae_turn_result` still
omits `context_refs`, and Dolgorae-authored prompts/requests never carry them. When answering a pending
interaction (`POST /v2/sessions/{id}/interactions/{iid}/answer`,
`dolgorae_interaction_answer`, or `dolgorae session answer`), echo `turn_id`,
`session_generation`, `expected_interaction_revision`, and `decision_id`;
`expected_session_revision` (`--expected-session-revision` in CLI) is optional
and deprecated (`deprecated_since: "0.2.1"`,
`replacement: expected_interaction_revision`,
`removal_condition: after a released Gul version omits expected_session_revision`),
accepting omission or explicit `null` (or an integer within
`[stored_interaction_rev, session.snapshot.revision]`, rejecting non-`u64`
values with `400 BAD_REQUEST` and out-of-range values with `409 SNAPSHOT_CONFLICT`).

Current driver verification depth (`docs/protocol/drivers-v2.md`):

- `codex-app`: offline fake-stdio tests, bounded opt-in live smoke verification
  (`TASK-103`, `TASK-109`, and `EPIC-028` validation), direct live CLI
  protocol characterization (`TASK-105`), shared runtime port, revised SPI/core/driver contract
  conformance, shared base conformance verification (`EPIC-028` / `TASK-108`
  through `TASK-111`), base session constraints, effective settings report,
  pre-creation `account/read` authentication checks, binary identity
  (`TASK-124`), tool surface control, two-group configuration isolation
  (Group 1 enforced on `required: true` while Group 2 stays partial with global
  instructions and skills reported), decoupled web search (`TASK-125`), and
  caller-supplied stdio `mcp_servers` (launch-time only; never persisted or
  replayed across `resume`, which retains only Dolgorae's internal `"dolgorae"`
  mailbox server and reports `effective_settings.mcp_servers.value = []`) with
  pre-turn attach verification (`features.caller_mcp_attach_verification = true`;
  `require_mcp_attach_verification` omitted/`null` defaults to `true`, and
  passing `false` still fails closed on observed attach failures), tool count and
  sandbox-boundary reporting, the MCP `allow` rule, and `env` secret redaction
  (`TASK-126`, `TASK-153`), `read_roots`
  validation, canonicalization, effective reporting, and `required`/`optional`
  handling (`TASK-135`), extended durable `tool_activity` records (`TASK-136`),
  and shared constraint conformance plus isolated live `codex-cli >= 0.179.0`
  verification and minimum version qualification
  (`minimum_version: "0.179.0"`, `TASK-127`, `TASK-162`).
- `agy-acp`: offline fake-stdio tests, direct live CLI protocol
  characterization (`TASK-105`), shared runtime port (`TASK-112`), base
  contract conformance (`TASK-113`), session constraint contract and shared
  constraint conformance (`TASK-133`), and authorized live `agy >= 1.6.2`
  verification and minimum version qualification
  (`minimum_version: "1.6.2"`, `TASK-114`, `TASK-162`;
  `write_scope`, `read_scope`, `read_roots`, `network_access`,
  `non_persistent_history`, `config_isolation` — with optional `-32000 Auth`
  unisolated fallback reporting all-`false`/`unverified` — `tool_surface`, and
  `supports_caller_mcp_attach_verification() == false` remain honestly
  unverified/fail-closed on `agy 1.5.25` — omitting
  `require_mcp_attach_verification` (or passing `null`/`false`) on
  `POST /v2/sessions` or `dolgorae_session_start` (nullable boolean;
  non-boolean non-`null` fails `400`, explicit `true` fails `501`) forwards
  caller `mcp_servers` at launch with
  `effective_settings.mcp_servers.evidence = "unverified"`; residual saved
  permission grants and file-backed OAuth isolation are tracked in `DF-V2-008`).
- `claude-wire`: offline fake-stdio tests, direct live CLI protocol
  characterization (`TASK-105`), shared runtime port (`TASK-115`), base
  contract conformance (`TASK-116`, structured `DriverFeatures` and
  `SessionCapabilities`, Section 9 `output_schema_override` enforcement across
  Core and driver, non-failing per-turn effort `effort_applied: false`,
  extended interactions, classified errors preserving `native_code`, and all 10
  shared base conformance scenarios), session constraint contract (`TASK-134`,
  Claude billing/cloud env scrubbing, pre-creation `claude auth status --json`
  plus post-creation `system/init` `usage_billed` kill-switch with core
  `effective_settings` snapshot persistence, constrained launch flags with
  unconstrained parity, pre-turn `mcp_status` attach verification +
  `--allowedTools` provider `allow`, `read_roots` write-denial across all
  approval policies, extended `ToolActivity`, and all 8 shared constraint
  conformance scenarios + negative controls), and authorized live `claude >=
  2.1.356` verification and minimum version qualification
  (`minimum_version: "2.1.356"`, `TASK-117` / `EPIC-030`,
  `TASK-162`: bounded pre-turn `mcp_status` polling
  past `"pending"`, promoted `config_isolation` Group 1 `dolgorae_enforced`
  after confirming removal of hooks, user MCPs, user/marketplace plugins, and
  hosted `claude.ai` connectors with post-turn `system/init` cross-check,
  `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` for Group 2 while keeping Group 2
  `evidence: "unverified"` due to absent protocol confirmation, and full
  end-to-end live driver + full-stack `dolgorae serve` / CLI / `dolgorae mcp`
  manual E2E verification of unattended workspace editing with native
  `output_schema`, `read_roots`, interactive CLI approval + daemon restart
  resume, caller MCP silent allow, `WebSearch`, and non-persistent history).
- `grok-acp`: offline fake-stdio tests, direct live CLI protocol
  characterization (`TASK-144`), shared runtime integration and scoped Grok
  auth-override scrubbing (`XAI_API_KEY` and `CURSOR_API_KEY`, `TASK-145`,
  narrowed in `TASK-163`), all 10
  shared base conformance scenarios plus all 8 shared constraint conformance
  scenarios and 8 negative controls (`TASK-145` / `TASK-146`), 4-driver CLI
  parity and E2E wiring, and authorized live `grok >= 2.0.21` verification and
  minimum version qualification (`minimum_version: "2.0.21"`, `TASK-147` /
  `EPIC-038`; `write_scope`, `read_scope`, `read_roots`, `network_access`,
  `non_persistent_history`, `config_isolation`, `tool_surface`, `web_search`,
  and `supports_caller_mcp_attach_verification() == false` remain honestly
  unverified/fail-closed on `grok 2.0.21` — omitting
  `require_mcp_attach_verification` (or passing `null`/`false`; explicit `true`
  fails `501`) forwards caller `mcp_servers` at launch with
  `effective_settings.mcp_servers.evidence = "unverified"`).

- `zcode-app`: all 10 shared base and all 8 shared constraint conformance scenarios,
  5-driver activity status parity, and authorized live `zcode >= 0.18.4` verification
  and minimum version qualification (`minimum_version: "0.18.4"`, `TASK-151` /
  `EPIC-039`). `config_isolation`, `tool_surface`, `network_access: false`, and
  `web_search` can be enforced. `write_scope` and `read_roots` need
  `config_isolation` and a tool surface without the shell and subagents. Every tool
  restriction also needs `config_isolation` when mailbox tools or caller-supplied
  `mcp_servers` (forwarded by default when `require_mcp_attach_verification` is
  omitted, `null`, or `false` with `evidence = "unverified"`; explicit `true`
  fails `501`, requiring `[A-Za-z0-9_-]+` names without `__` or
  leading/trailing `_`) are injected or when more than read and search tools
  remain, such as `Write`. `read_scope` and
  `non_persistent_history` always fail with `501` when required. An isolated session
  cannot be resumed. The driver needs ZCode Desktop with a Z.AI Individual Coding
  Plan login. It reads that login, caches a content-hashed code-signature
  fingerprint in memory with live digest revalidation before reuse, and refuses
  `enc:v2:os:` Keychain decryption when `DOLGORAE_ZCODE_BIN` is set
  (`override_keychain_disallowed`; use `DOLGORAE_ZCODE_APP_BUNDLE` for custom
  signed bundles). Denylist enforcement covers strict `0.18.x (>= 0.18.4, < 0.19.0)`
  with a secondary `toolCount` check on isolated empty-MCP sessions; `/rewind` and
  `/fork` are refused only in write- or `read_roots`-constrained sessions.
  App-server `stderr` tails are scrubbed against all session secrets (including
  up to 8 deduplicated dropped keys, `DOLGORAE_ACTOR_TOKEN`, and
  multi-line/JSON-escaped MCP env values) while helper errors stay fixed-text
  allowlisted (`TASK-164`). When the signature check fails, `driver list` shows
  the driver as unavailable with the reason. An `auth` error names the step that
  failed; fix it in the ZCode app, and never read or edit `~/.zcode` yourself.
  Set `DOLGORAE_ZCODE_BIN` only to a program that the user trusts with the plan
  key, because it replaces the signed app-server.

Use only the drivers that `dolgorae driver list` reports as available.

Child-process environment hygiene (`TASK-163`, `ADR-006` Decision 1): every
driver strips `DOLGORAE_ACTOR_TOKEN`, `DOLGORAE_*` overrides, inherited
`AQUARIUM_CONTEXT`, and only its own provider auth/endpoint override variables
across `probe()`, auth checks, `start_session()`, and `resume_session()`
(`codex-app`: `OPENAI_API_KEY`; `claude-wire`: `ANTHROPIC_API_KEY`,
`CLAUDE_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`,
`CLAUDE_CODE_USE_VERTEX`, `CLAUDE_CODE_USE_FOUNDRY`; `agy-acp`:
`GEMINI_API_KEY`, `GOOGLE_API_KEY`, `GOOGLE_GENAI_USE_VERTEXAI`; `grok-acp`:
`XAI_API_KEY`, `CURSOR_API_KEY`; `zcode-app`: `ZCODE_*`, `ZAI_*` variables
containing `_OAUTH_` or ending in `_BASE_URL` (covering `ZAI_OAUTH_ORIGIN` and
`ZAI_PRODUCTION_OAUTH_*`), and `BIGMODEL_*` ending in `_BASE_URL`, while keeping
`decrypt.rs` on
`env_clear()`). Foreign provider keys and runtime variables such as
`NODE_OPTIONS`, `VERCEL_OIDC_TOKEN`, and `AI_GATEWAY_API_KEY` remain available
to child workspace commands.

Expanded ecosystem workflows (Haeryong and Aquarium playbooks) remain scoped to
`EPIC-032`.

## Safety and Authorization Boundaries

1. Confirm that the user explicitly requested a Dolgorae operation. Presence of
   this skill or a `.dolgorae/` directory never authorizes starting a daemon,
   launching external CLI sessions, using live accounts, mutating credentials,
   permanently purging stored sessions (`purge`), or cancelling active work.
2. Always resolve and verify the exact executable before acting:

   ```sh
   command -v dolgorae
   dolgorae version --json
   dolgorae driver list    # shorthand alias: dolgorae drivers
   ```

3. Consult the canonical v2 contracts in the repository before calling HTTP/SSE
   or MCP interfaces:
   - `docs/specs/README.md`
   - `docs/protocol/openapi-v2.yaml`
   - `docs/protocol/mcp-v2.md`
   - `docs/protocol/drivers-v2.md`
4. Treat `dolgorae serve` UDS connections as same-user `LOCAL_PEERCRED`
   authenticated and treat `dolgorae mcp --scoped` as strictly bound to its
   `DOLGORAE_ACTOR_TOKEN` actor scope.
