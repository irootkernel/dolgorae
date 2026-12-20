# Phase 1 Consumer Hardening for Doksuri and Gul (Pre-TIDE Additive Improvements)

- **Status**: Active `Detailed SOT` Work Dossier (Consumer Epic: `EPIC-040`)
- **Date**: 2026-12-21
- **Target Repository**: `irootkernel/dolgorae`
- **Canonical Roadmap Authority**: [docs/roadmap/README.md](../roadmap/README.md) (`docs/roadmap/README.md` remains the sole owner of epic/task identity, ordering, dependencies, lifecycle vocabulary, and delivery status)
- **Audited Baseline**: Post-`EPIC-039` / `TASK-152` (`HEAD ee302dd`, `SQLite SCHEMA_VERSION = 8`, 11-crate Rust 2024 workspace)
  - **Roadmap High-Water Marks**: `EPIC-039`, `TASK-152` (Adopted IDs: **`EPIC-040`**, **`TASK-153`..`TASK-156`**)
  - **ADR High-Water Mark**: `ADR-005`
  - **Verified Production Line Counts (`python3 tools/check_v2_guards.py`)**:
    - Core group (`dolgorae-spi` + `dolgorae-core` + `dolgorae-api` + `dolgorae-mcp` + `dolgorae-cli`): **`20,253 / 22,000`** (`1,747` lines headroom)
    - `dolgorae-driver-runtime`: **`1,995 / 2,000`** (**`5` lines headroom**)
    - Per-driver budget: `<= 5,000` (`driver-zcode-app`: `4,125 / 5,000`; `driver-grok-acp`: `2,199 / 5,000`; `driver-claude-wire`: `2,199 / 5,000`; `driver-agy-acp`: `2,196 / 5,000`; `driver-codex-app`: `2,011 / 5,000`)
- **Compatibility Classification**: **100% Additive & Backward-Compatible** (zero SQLite schema version bump; zero breaking changes to existing `Gul` or `Haeryong` v2 UDS HTTP/SSE, MCP, or CLI callers)

## 1. Objective and Phase 1 Scope Boundary

Dolgorae v2 is Root Kernel's unified multi-provider agent runtime wrapping all five Tier-1 structured CLI providers (`codex-app`, `claude-wire`, `agy-acp`, `grok-acp`, `zcode-app`). During **Aquarium First Impact Phase 1** (immediately prior to `Gul INIT-08`), `EPIC-040` bundles four self-contained, zero-throwaway improvements so Dolgorae is ready for **Doksuri** (`seventeenthearth/doksuri`) and **Gul** (`irootkernel/gul`) adoption without disturbing active Phase 1 host operations or pre-empting future `Model 2-B` (`Board` + Named Dolgoraes) work:

1. **Opt-in unverified caller `mcp_servers` forwarding across all five drivers (`TASK-153`)**: unblocks Doksuri external MCP tool injection on `agy-acp`, `grok-acp`, and `zcode-app` while preserving default fail-closed verification on `codex-app` and `claude-wire`.
2. **macOS `PGID` zombie `EPERM` settle-polling fix (`TASK-154`, promoting `DF-V2-010`)**: prevents false `pgid_empty: "unknown"` teardown proofs on macOS in `dolgorae-driver-runtime` for Doksuri `AGCONN-009` and Haeryong `EPIC-012`.
3. **Interaction answer optimistic-concurrency (`expected_session_revision`) relaxation (`TASK-155`, promoting `DF-V2-006`)**: eliminates spurious `409 SNAPSHOT_CONFLICT` responses in Gul, Doksuri, and MCP/CLI hosts when concurrent `usage` or `tool_activity` events advance `session.revision` while an interaction remains pending at the same `interaction_revision`, keeping `ApprovalPolicy::AutoApproveScoped` (`UserQuestion -> Deny`) unchanged.
4. **Single-turn final result read endpoint (`GET /v2/sessions/{session_id}/turns/{turn_id}/result`) and `ADR-0018` `config.template.yaml` repository hygiene (`TASK-156`)**: lets Gul and Doksuri read a turn's status record and final assistant output/structured JSON in one bounded read without paginating `/timeline`, while keeping `TASK-128` status-only turn routes unchanged.

### Settled Design Decisions (Approved by Master)

- **`AutoApproveScoped` + `UserQuestion` (`TASK-155`)**: **Keep default unchanged (`UserQuestion -> Deny`)**. Unattended Haeryong workspace-editing sessions (`docs/specs/README.md` §13.4) and Shared Driver Conformance Scenario 8B (`crates/drivers/dolgorae-driver-runtime/src/conformance/scenarios.rs:1597-1705`) remain 100% untouched. Future `UserQuestion -> Ask` routing under non-interactive modes belongs to `Model 2-B` (`ApprovalPolicy::Yolo` / `Board`).
- **`PGID_SETTLE_TIMEOUT` (`TASK-154`)**: Raise from `150 ms` to **`300 ms`** (`0` net production lines; normal empty process groups return on the first poll in ~2 ms with zero added latency).
- **`config.template.yaml` `isolation_dir` (`TASK-156`)**: Use a **portable placeholder** (`isolation_dir: /path/to/_scratch/dolgorae`) with a commented example in tracked `/config.template.yaml` so tracked repository files contain no machine-specific paths; gitignore `/config.yaml`.

### Explicit Non-Goals and Phase 1 Guardrails

- **Host-Pinning Isolation (`First Impact` `ADR-0008`)**: Implement and verify inside isolated temporary homes (`make test`) only. Do **not** overwrite `~/.local/bin/dolgorae` or `~/.agents/skills/use-dolgorae`, and never touch the user's real `~/.dolgorae` directory during Phase 1 (`Gul INIT-08`).
- **Keep Default Home at `~/.dolgorae`**: Do **not** change Dolgorae's default runtime home (`~/.dolgorae`, `ADR-002` Amendment 3) in this Epic. Consolidated `~/.root-kernel/dolgorae` home migration belongs to Wave 4A (`dolgorae v0.3.0`) alongside `TIDE-CLI`/`1`.
- **Keep Deprecated `DriverCapabilities` Booleans Intact (`EPIC-033` Stays `PLANNED`)**: `Gul` (`internal/dolgoraev2/types.go`) still deserializes `supports_effort`, `supports_interactive_approval`, `native_output_schema`, `supports_mcp_injection`, and `supports_resume`. Do not remove or alter those deprecated booleans.
- **No Internal `Board` / Named-Agent / `Yolo` Changes Here**: Internal communication unification onto `Board`, Named Dolgoraes, individual memory, and `ApprovalPolicy::Yolo` remain scoped to future `Model 2-B` (`v0.4.0`, `EPIC-041+`).

## 2. Detailed Technical Design by Workstream

### 2.1 Workstream 1 (`TASK-153`): Opt-In Unverified Caller `mcp_servers` Forwarding Across All Five Drivers

#### Problem Statement

Doksuri injects its external project-management stdio MCP server into agent sessions across all five providers. Auditing all five driver crates (and Shared Conformance Scenario 16 in `crates/drivers/dolgorae-driver-runtime/src/conformance/constraints.rs:1000-1155`) confirms that `driver-agy-acp` (`src/launch.rs`), `driver-grok-acp` (`src/launch.rs`), and `driver-zcode-app` (`src/launch.rs`, `src/protocol.rs`, `src/constraints.rs`, `src/interactions.rs`) **already** serialize caller `spec.mcp_servers` onto their session-open wire requests (`session/new` / `session/create`), forward `AQUARIUM_CONTEXT` injected by `dolgorae-core` into each `McpServerInjection.env`, register caller server names in `mcp_allow_rule_servers(&spec.mcp_servers)` (`McpAllowEnforcer::Dolgorae`), preserve `WaitForMcpServers` on ZCode when `!spec.mcp_servers.is_empty()`, and populate `effective_settings.mcp_servers` via `verify_attached_mcps_from_value(..., &spec.mcp_servers)` (returning `SettingEvidence::Unverified` with `attached: true, tool_count: 0, runs_outside_provider_sandbox: true` when the provider protocol exposes no synchronous per-session attach proof).

However, caller `mcp_servers` are currently hard-blocked on `agy-acp`, `grok-acp`, and `zcode-app` by two unconditional fail-closed checks in `crates/dolgorae-core/src/engine.rs`:

1. Pre-spawn check in `CoreEngine::create_session` (`engine.rs:746-752`): rejects non-empty `req.mcp_servers` with `501 DRIVER_UNSUPPORTED` whenever `!driver.supports_caller_mcp_attach_verification()`.
2. Post-handshake check in `assemble_and_verify_effective_settings` (`engine.rs:3385-3405`, inside `L3363-3444`): rejects non-empty `caller_mcp_servers` with `501 DRIVER_UNSUPPORTED` whenever `effective.mcp_servers.evidence == SettingEvidence::Unverified`.

#### Required Changes

1. **Canonical Docs First (`docs/specs/README.md` §11.1, §13.4 & §13.6, `ADR-002` Decision 5 Amendment, `ADR-005` Decision 9 Amendment, `docs/protocol/openapi-v2.yaml`, `docs/protocol/mcp-v2.md`, `docs/protocol/drivers-v2.md`, `docs/protocol/provider-differences.md`, `skills/use-dolgorae/SKILL.md`, `CHANGELOG.md`)**:
   - Define an opt-in boolean field `require_mcp_attach_verification` (default: `true`) on session creation (`POST /v2/sessions` and External Host MCP `dolgorae_session_start`).
   - Amend `ADR-005` Decision 9 (and corresponding prose in `docs/specs/README.md` §13.4 / §13.6, `docs/protocol/provider-differences.md`, and `CHANGELOG.md:26` under `v0.2.1 - Unreleased`) to state that `zcode-app`, `agy-acp`, and `grok-acp` keep `supports_caller_mcp_attach_verification() == false` and refuse caller-supplied `mcp_servers` by default (`require_mcp_attach_verification: true`), while permitting best-effort launch-time forwarding when the caller explicitly passes `require_mcp_attach_verification: false`, reporting `effective_settings.mcp_servers.evidence = "unverified"`.
   - Define the wire semantics of `effective_settings.mcp_servers` when `evidence == "unverified"` across `docs/specs/README.md` §13.6, `docs/protocol/openapi-v2.yaml`, and `ADR-002` Decision 5: keep the existing `AttachedMcpServer` wire shape (`attached: true, tool_count: 0, runs_outside_provider_sandbox: true`) unchanged and specify explicitly that under `evidence == "unverified"`, `attached: true` means *"declared and forwarded at launch (attachment not synchronously verified)"* and `tool_count: 0` means *"unknown (not synchronously observable)"*.
   - Amend `ADR-002` Decision 5 (and `docs/specs/README.md` §13.4 / §13.6) to document the `zcode-app` `0.18.4` exception to the rule that attaching caller MCP servers never downgrades `required: true` constraints, and document provider-specific invariants when `require_mcp_attach_verification: false` is used:
     - On `zcode-app`: server names must satisfy `validate_mcp_server_names` (`crates/drivers/driver-zcode-app/src/launch.rs:291-309`: ASCII alphanumeric, `-`, and single `_` separators only; no `__` and no leading/trailing `_`, returning `400 BAD_REQUEST` / `InvalidConfig` otherwise) so `mcp__<server>__<tool>` parsing for the silent `allow` rule remains unambiguous. Non-empty `mcp_servers` switches ZCode tool filtering from `ToolList::Allow` to `ToolList::Deny` (`crates/drivers/driver-zcode-app/src/constraints.rs:95-122`), so on `zcode-app` `0.18.4`:
       - Enforced (`required: true`) `tool_surface`, `network_access: false`, or `web_search: false` requires `config_isolation: { value: true, required: true }`.
       - Enforced (`required: true`) `write_scope` or `read_roots` requires **both** `config_isolation: { value: true, required: true }` and a constraint that removes `Bash` (such as `network_access: false` or a restricted `tool_surface`; `Agent` is removed automatically under `ToolList::Deny`).
     - On `agy-acp`: preserve the documented flat `mcp_<server>_<tool>` prefix-collision residual (`docs/specs/README.md` §13.6) when Group 1 `config_isolation` is not active.
     - Across all drivers: caller `mcp_servers` remain launch-time only (never persisted to SQLite; `resume_session` passes `&[]` and does not replay them).
2. **Capability Discovery (`dolgorae-spi` & Drivers)**:
   - Add `#[serde(default)] pub caller_mcp_attach_verification: Option<bool>` to `DriverFeatures` in `crates/dolgorae-spi/src/lib.rs` so `GET /v2/capabilities` advertises per-driver verification support (`Some(true)` on `driver-codex-app` and `driver-claude-wire`; `Some(false)` on `driver-agy-acp`, `driver-grok-acp`, and `driver-zcode-app`). Keep all deprecated `DriverCapabilities` booleans unchanged.
   - Update `DriverFeatures` literals in `crates/dolgorae-spi/src/lib.rs:2683` (unit test), all five drivers' `src/lib.rs` (`probe()`), all five drivers' `tests/conformance.rs` (`expectations.features`), `crates/drivers/dolgorae-driver-runtime/src/conformance/negative_controls.rs` (`mock_features()`), and `crates/drivers/dolgorae-driver-runtime/src/conformance/constraint_negative_controls.rs` (`L114` `expectations().features` and `L200` mock `probe()`) without altering shared conformance logic.
3. **Core Engine & API/MCP/CLI Wiring (`dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, `dolgorae-cli`)**:
   - Add `#[serde(default = "default_true")] pub require_mcp_attach_verification: bool` to `CreateSessionRequest` in `crates/dolgorae-core/src/types.rs` (updating existing struct literals including `crates/dolgorae-cli/src/commands.rs:324` and `crates/dolgorae-mcp/src/tools.rs:791` with `require_mcp_attach_verification: true`).
   - In `CoreEngine::create_session` (`crates/dolgorae-core/src/engine.rs:746-752`):
     - Always keep `ScopedActor` rejection (`403 FORBIDDEN_SCOPE`), `dolgorae_spi::validate_caller_mcp_servers(&req.mcp_servers)` (`400 BAD_REQUEST`), `caps.mcp_injection_supported()` check (`501 DRIVER_UNSUPPORTED`), and `tool_surface.allowed_mcp_servers` enforcement unchanged.
     - Gate the pre-spawn `!driver.supports_caller_mcp_attach_verification()` rejection on `req.require_mcp_attach_verification`.
   - In `assemble_and_verify_effective_settings` (`engine.rs:3363-3444`):
     - Pass `require_mcp_attach_verification: bool` (`resume_session` passes `true` with empty `&[]`).
     - When `effective.mcp_servers.evidence == SettingEvidence::Unverified`: reject with `501 DRIVER_UNSUPPORTED` if `require_mcp_attach_verification` is `true`; allow and preserve `SettingEvidence::Unverified` (with `runs_outside_provider_sandbox: true`) if `false`.
     - When `effective.mcp_servers.evidence != SettingEvidence::Unverified` (`ProviderReported` / `DolgoraeEnforced`): continue checking that every declared server reported `attached == true` regardless of `require_mcp_attach_verification`, so observed attachment failures on `codex-app` or `claude-wire` (or explicit driver RPC MCP attach errors returning `DriverError::Unsupported`) never pass silently.
   - Expose optional `require_mcp_attach_verification` (`type: boolean`, `default: true`) in `docs/protocol/openapi-v2.yaml` (`CreateSessionRequest`) and `crates/dolgorae-mcp/src/tools.rs` (`dolgorae_session_start`). Both HTTP (`#[serde(default = "default_true")] pub require_mcp_attach_verification: bool`) and MCP (when the key is absent default `true`; when present—including explicit JSON `null` or any non-boolean—deserialize strictly as `bool`, without mapping JSON `null` to `true` via `opt_deser`) must reject explicit `null` and non-boolean values identically with `400 BAD_REQUEST`.

### 2.2 Workstream 2 (`TASK-154`): Poll Past Transient macOS Zombie `EPERM` During `PGID` Teardown (`DF-V2-010`)

#### Problem Statement

In `crates/drivers/dolgorae-driver-runtime/src/process.rs:242-272`, `check_pgid_empty_async` runs `/bin/kill -0 -- -<pgid>` (`LC_ALL=C`). On macOS (Darwin XNU), when all live processes in a process group have exited but one or more dead child processes (such as provider-spawned MCP server subprocesses) have not yet been reaped by the kernel/init parent, `kill -0 -<pgid>` fails with `"Operation not permitted"` (`EPERM`) rather than `"No such process"` (`ESRCH`). `interpret_probe` maps that output to `PgidEmptyStatus::Unknown`, and `wait_pgid_empty_async` (`process.rs:263-272`) immediately stops polling because line 267 checks `status != PgidEmptyStatus::NotEmpty`.

As recorded in `DF-V2-010`, this premature loop exit causes `DriverSession::close()` to report `exit_proof.pgid_empty = "unknown"` for a process group that becomes empty milliseconds later, forcing `crates/drivers/driver-zcode-app/tests/live_zcode_constraints.rs:234-243` to carry a 5-second workaround and risking false orphan alerts in Haeryong `EPIC-012` and Doksuri `AGCONN-009`.

#### Required Changes (Strict `<= 1,998 / 2,000` Production Line Budget)

- **CRITICAL Line-Budget Guard**: `dolgorae-driver-runtime` is at **`1,995 / 2,000`** physical production lines (`5` lines of headroom under the `tools/check_v2_guards.py` `2,000`-line ceiling). The net production diff in `crates/drivers/dolgorae-driver-runtime/src/` MUST stay **`<= 3` net lines (`<= 1,998 / 2,000` after `cargo fmt`)**, leaving `>= 2` lines of safety margin.
- **Probe-Return Deadline & Existing `/bin/kill` Contract**: `check_pgid_empty_async` (`process.rs:259-261`) invokes OS `/bin/kill -0 -- -<pgid>` (a single `kill(2)` syscall) using the non-timeout invocation contract shared across `process.rs` (`L260, L279, L294, L312, L323, L376, L397, L407`), and `interpret_probe` (`L242-257`) maps spawn/exec `Err(_)` and non-`"no such process"` stderr to `PgidEmptyStatus::Unknown`. Polling evaluates `deadline` upon probe return; per-probe child-kill timeout machinery is intentionally out of scope under the `1,995 / 2,000` production line ceiling. Document this contract in `docs/protocol/drivers-v2.md` (not as comments inside `process.rs`, since `tools/check_v2_guards.py` counts non-test comments toward physical lines).
- In `crates/drivers/dolgorae-driver-runtime/src/process.rs`:
  - Raise `PGID_SETTLE_TIMEOUT` (`process.rs:23`) from `150 ms` to **`300 ms`** (`0` net lines; normal empty groups return on the first poll in ~2 ms).
  - Replace `wait_pgid_empty_async` (`process.rs:263-272`) in-place with a required compact probe-injection helper (`poll_pgid_until_empty`, using inline `impl FnMut() -> Fut` with no multi-line `where` clause; `terminate_pgid_async`'s two call sites both pass `PGID_SETTLE_TIMEOUT`, so removing the redundant wrapper/parameter keeps the net diff within **`<= 3` lines** and `dolgorae-driver-runtime <= 1,998 / 2,000` after `cargo fmt`): bind `let rem = deadline.saturating_duration_since(Instant::now());`, return immediately when **`status == PgidEmptyStatus::Empty || rem.is_zero()`**, and sleep `PGID_POLL_INTERVAL.min(rem)` (staying under `rustfmt`'s 100-column width and preventing oversleeping past `deadline`).
  - Keep `terminate_pgid_async` (`process.rs:322`) escalating `kill -KILL -<pgid>` only when `st == PgidEmptyStatus::NotEmpty && !escalated`, and keep `run_reaper_loop` (`process.rs:397`) unchanged (`!= PgidEmptyStatus::NotEmpty`) because `Drop` cleanup does not return an `ExitProof` and zombies cannot be killed with `SIGKILL`.
- Add unit tests inside `#[cfg(test)] mod tests` at the bottom of `process.rs` (excluded from production line counts by `tools/check_v2_guards.py`) covering:
  1. Probe sequence `Unknown` -> `Unknown` -> `Empty` within deadline returning `PgidEmptyStatus::Empty`.
  2. Probe sequence `NotEmpty` -> `Unknown` -> `Empty` returning `PgidEmptyStatus::Empty`.
  3. Persistent `Unknown` past deadline returning `PgidEmptyStatus::Unknown`.
  4. A slow/delayed probe whose return crosses `deadline` returning `PgidEmptyStatus::Unknown` immediately without an extra sleep.
- Remove the `DF-V2-010` 5-second `Unknown` workaround in `crates/drivers/driver-zcode-app/tests/live_zcode_constraints.rs:232-256` (asserting `PgidEmptyStatus::Empty` directly), update `docs/protocol/drivers-v2.md:826` (replacing the active `DF-V2-010` macOS teardown note and recording the `/bin/kill -0` probe-return deadline contract), and promote `DF-V2-010` from `Active Items` to `Promoted Items` in `docs/deferred-feedback/README.md`.

### 2.3 Workstream 3 (`TASK-155`): Relax Interaction Answer `expected_session_revision` OCC (`DF-V2-006`)

#### Problem Statement

In `crates/dolgorae-core/src/store/interactions.rs:816-907`, `validate_interaction_answer_tx` already enforces five exact concurrency and lifecycle invariants before delivering an answer to a live driver:

1. Session lifecycle `status == SessionStatus::Active`
2. Target interaction `status == InteractionStatus::Pending`
3. `req.turn_id == stored_turn_id`
4. `req.session_generation == session.snapshot.session_generation && req.session_generation == stored_gen`
5. `req.expected_interaction_revision == session.snapshot.interaction_revision`

Requiring strict equality `req.expected_session_revision == session.snapshot.revision` (`interactions.rs:881`) causes spurious `409 SNAPSHOT_CONFLICT` errors whenever unrelated durable events (`usage`, parallel `tool_activity`, `mailbox_received`) append after the interaction card was displayed, even though `interaction_revision` has not changed. Moreover, when `activity_status_changed` co-fires in the same `record_interaction_requested` transaction (`interactions.rs:283-299`), `interactions.interaction_revision = N` (which is also the SSE `id: N` of the `interaction_requested` frame) while `interactions.session_revision = N + 1`. Existing `Gul` (`internal/engine/engine.go:1161`) always serializes `expected_session_revision` as a non-omitted `uint64`.

#### Required Changes

1. **Optional Field & Race-Proof Lower Bound**:
   - Change `AnswerInteractionRequest.expected_session_revision` in `crates/dolgorae-core/src/types.rs:715` to `#[serde(default, skip_serializing_if = "Option::is_none")] pub expected_session_revision: Option<u64>`.
   - Query `stored_interaction_rev` (`interactions.interaction_revision`) alongside `turn_id, session_generation, status, decisions_json, max_response_bytes` in `validate_interaction_answer_tx` (`interactions.rs:816-907`).
   - Keep `status == Active`, `interaction.status == Pending`, `turn_id`, `session_generation`, and `expected_interaction_revision == session.snapshot.interaction_revision` strictly enforced.
   - For `req.expected_session_revision`:
     - **Omitted vs explicit JSON `null` equivalence**: Both omitting `expected_session_revision` and passing explicit JSON `null` deserialize to `None` identically across HTTP (`#[serde(default, skip_serializing_if = "Option::is_none")] Option<u64>`, OpenAPI 3.1 `type: ["integer", "null"], minimum: 0`) and External Host MCP (`opt_deser::<u64>`, JSON Schema `type: ["integer", "null"], minimum: 0`). Invalid non-`u64` inputs (negative integers such as `-1`, strings such as `"5"`, floats such as `1.5`, booleans, and integers `> u64::MAX`) fail closed with `400 BAD_REQUEST` on both HTTP and MCP.
     - When `None` (omitted or explicit `null` by HTTP, MCP `dolgorae_interaction_answer`, or CLI `dolgorae session answer` callers): proceed once `expected_interaction_revision`, `session_generation`, and `turn_id` match.
     - When `Some(expected_srev)` (sent by existing `Gul` and legacy callers): require **`stored_interaction_rev <= expected_srev && expected_srev <= session.snapshot.revision`**, returning `409 SNAPSHOT_CONFLICT` only if `expected_srev < stored_interaction_rev` (stale snapshot predating the interaction card, preserving existing negative test `expected_session_revision = 0`) or `expected_srev > session.snapshot.revision` (impossible future revision). Using `stored_interaction_rev` as the lower bound safely accepts both `InteractionRecord.session_revision` (`N + 1`) and the `interaction_requested` SSE `id:` (`N`) when `activity_status_changed` co-fires.
2. **Deprecation Metadata & Multi-Surface Alignment (`specs` §11.4)**:
   - Mark `expected_session_revision` optional and deprecated with all three §11.4 attributes (`deprecated_since`, `replacement: expected_interaction_revision`, `removal_condition: after a released Gul version omits expected_session_revision`) across `docs/specs/README.md` §7, `docs/protocol/openapi-v2.yaml` (`type: ["integer", "null"], minimum: 0`), `docs/protocol/mcp-v2.md`, and `skills/use-dolgorae/SKILL.md`.
   - Update `crates/dolgorae-mcp/src/tools.rs` (`dolgorae_interaction_answer`): remove `"expected_session_revision"` from `"required"`, set its schema to `{"type": ["integer", "null"], "minimum": 0}`, and parse via `opt_deser::<u64>(&args, "expected_session_revision")?`.
   - Update `crates/dolgorae-cli/src/{main.rs,commands.rs}`: change `--expected-session-revision` to `Option<u64>`.
   - Promote `DF-V2-006` from `Active Items` to `Promoted Items` in `docs/deferred-feedback/README.md`.
3. **`AutoApproveScoped` `UserQuestion` Policy (Settled — Option A1)**:
   - Do **not** modify `dolgorae-spi::evaluate_interaction` (`crates/dolgorae-spi/src/lib.rs:2306, 2376-2380`) or Shared Conformance Scenario 8B (`scenarios.rs:1597-1705`). `AutoApproveScoped` continues to deny `UserQuestion` deterministically for unattended consumers.

### 2.4 Workstream 4 (`TASK-156`): Single-Turn Final Result Endpoint and `ADR-0018` Repo Config Template

#### Part A: Additive Single-Turn Final Result Surface (`GET /v2/sessions/{session_id}/turns/{turn_id}/result`)

`GET /v2/sessions/{session_id}/turns` and `GET /v2/sessions/{session_id}/turns/{turn_id}` (`TASK-128`, `docs/specs/README.md` §14.1) intentionally omit assistant output bodies for lightweight status polling. Consumers that want a turn's final answer or validated structured JSON currently have to paginate `/timeline` and re-implement Dolgorae's post-denial assistant-message filtering logic (`derive_turn_completion_tx` in `crates/dolgorae-core/src/store/turns.rs:1053-1244`).

**Required Additive Contract (Zero SQLite Schema Migration; `SCHEMA_VERSION = 8` Unchanged)**:

1. **Keep Existing Status-Only Routes Untouched**: `GET /v2/sessions/{session_id}/turns`, `GET /v2/sessions/{session_id}/turns/{turn_id}`, `dolgorae_turn_list`, and `dolgorae_turn_get` remain strictly status-only (`TurnListResponse` / `TurnRecord`).
2. **Add `TurnResult` and `TurnAssistantOutput` in `dolgorae-core` (`types.rs`, re-exported from `lib.rs`)**:
   - `TurnResult`:
     - `session_id: String`
     - `revision: u64`
     - `head_cursor: Cursor`
     - `turn: TurnRecord`
     - `assistant_message: Option<TurnAssistantOutput>`
     - `assistant_output_pruned: bool`
   - `TurnAssistantOutput`:
     - `cursor: Cursor`
     - `created_at: String`
     - `item_id: Option<String>`
     - `inline_text: Option<String>` (`<= 256 KiB` inline UTF-8 text; `None` when spilled to `artifact`)
     - `artifact: Option<ArtifactRef>` (content-addressed blob reference when `> 256 KiB`, readable via `GET /v2/artifacts/{artifact_id}`)
     - `structured_output: Option<Value>` (`None` whenever `artifact.is_some()` OR the serialized JSON length of `structured_output` exceeds `MAX_INLINE_BYTES` (`256 KiB`), so each inline field (`inline_text` and `structured_output`) stays strictly within the `256 KiB` inline bound)
     - `structured_output_omitted: bool` (`true` only when a non-null `structured_output` was omitted from `TurnAssistantOutput` because `artifact.is_some()` or serialized `structured_output` exceeded `256 KiB`; when `true`, consumers read `artifact` if present or fall back to `/timeline` when `artifact` is `None`, such as a short text paired with an oversized provider-supplied `structured_output`)
     - `schema_validation: Option<SchemaValidationResult>`
   - **Status-Gated Final Output & Shared Post-Denial Fidelity Helper (`turns.rs`)**:
     - Extract `find_final_assistant_message_tx` shared by both `derive_turn_completion_tx` (`L1053-1244`) and `get_turn_result` so pre-denial (`assistant_cursor < max_denied_cursor`) and `buffered_pre_denial_only == true` messages are never returned when a subsequent interaction on the same turn was denied.
     - Enforce explicit status gating on `TurnResult.assistant_message` so intermediate mid-turn preambles (e.g., Codex `agentMessage` emitted before tool execution) or partial/aborted text are never returned as a final answer:
       - `completed`: return the latest post-denial `assistant_message` via `find_final_assistant_message_tx`.
       - `failed` with `error_code == "OUTPUT_SCHEMA_MISMATCH"`: when a post-denial `assistant_message` was recorded, return it together with `schema_validation: Some({ validated: false, errors: [...] })`; when the turn completed without any assistant message (`turns.rs:1223-1234`), return `assistant_message: None` and consumers inspect `turn.error_details.validation_errors`.
       - `running`, `completed_after_denial`, other `failed` turns (without `OUTPUT_SCHEMA_MISMATCH`), `interrupted`, `interrupted_unknown`, and `unknown`: **always return `assistant_message: None`** (consumers needing partial or mid-turn messages read `/timeline`).
   - **Conservative `assistant_output_pruned` Predicate (Under Unchanged `SCHEMA_VERSION = 8`)**:
     - Returns `false` if any of the following holds:
       1. `assistant_message.is_some()`;
       2. The turn status is **not** eligible to return `assistant_message`—i.e., `!(turn.status == TurnRecordStatus::Completed || (turn.status == TurnRecordStatus::Failed && turn.error_code.as_deref() == Some("OUTPUT_SCHEMA_MISMATCH")))` (covering `running`, `completed_after_denial`, `TURN_FINALIZE_FAILED` and all other non-`OUTPUT_SCHEMA_MISMATCH` `failed` turns, `interrupted`, `interrupted_unknown`, and `unknown`, so a status-gated `None` is never misreported as pruned even if `turn_started` was pruned);
       3. `rec.earliest_retained_cursor <= 1` (no event pruning has occurred on this session);
       4. `session_events` retains `event_type = 'turn_started'` for `(session_id, turn_id)` (the turn started inside the retained event window);
       5. `session_events` retains `event_type = 'turn_completed'` for `(session_id, turn_id)` at cursor `C_target` AND some strictly earlier non-reserved turn (`earlier.rowid < target.rowid` in the same session) retains `event_type = 'turn_completed'` at cursor `C_earlier < C_target` (proving a recent direct-completion turn without `turn_started` completed inside the retained window after an earlier retained completion, while bounding by `C_earlier < C_target` so a late duplicate `turn_completed` on an older turn cannot mask a pruned turn).
     - Returns `true` otherwise as a conservative indicator that an assistant output on a `completed` or `OUTPUT_SCHEMA_MISMATCH`-`failed` turn may have been pruned from the bounded event ring without adding a SQLite column (`SCHEMA_VERSION = 8` stays unchanged). Turns lacking both retained `turn_started` and a bounded earlier `turn_completed` conservatively report `true`; late duplicate `complete_turn` interleaving remains a documented residual unless `complete_turn` is made idempotent in a future change.
   - **Authorization**: Same as `CoreEngine::get_turn` (`authorize_self_or_direct_child`, rejecting empty/whitespace `turn_id` with `400 BAD_REQUEST`, `'reserved'` or unknown turns with `404 NOT_FOUND`, and `self_only` mailbox actors or unrelated scoped actors with `403 FORBIDDEN_SCOPE`). `TurnResult` contains no `context_refs`, preserving `ADR-003` D11 automatically.
3. **Project Across HTTP, External Host MCP, and CLI**:
   - **HTTP (`dolgorae-api/src/server.rs`)**: `GET /v2/sessions/{session_id}/turns/{turn_id}/result` (22nd OpenAPI v2 path route / 27th HTTP operation; refresh the stale `'22-route'` doc comment at `server.rs:1`, and keep `UdsClient` generic using `get_json` with no route-specific wrapper).
   - **External Host MCP (`dolgorae-mcp/src/tools.rs`)**: `dolgorae_turn_result` (`{ session_id, turn_id }`, 19th External Host tool—updating `crates/dolgorae-mcp/tests/mcp_integration.rs:362` tool count assertion from `18` to `19`; Scoped Actor MCP stays at 7 tools). Document explicitly that when the serialized `TurnResult` exceeds `256 KiB` (for example, a ~128 KiB JSON answer present in both `inline_text` and `structured_output`), `dolgorae-mcp/src/server.rs:210-230` returns the standard `{ spilled: true, artifact, note }` spill envelope readable via `dolgorae_artifact_read`.
   - **CLI (`dolgorae-cli/src/{main.rs,commands.rs}`)**: `dolgorae session turn-result <session_id> <turn_id>` (human summary output + `--json`).
   - Synchronize `docs/specs/README.md` §14.1, `docs/protocol/openapi-v2.yaml`, `docs/protocol/mcp-v2.md`, and `skills/use-dolgorae/SKILL.md`.

#### Part B: `First Impact` `ADR-0018` Repository-Local Isolation Config Template

- Add tracked root `/config.template.yaml` using a portable placeholder (Master Q2 decision):
  ```yaml
  # Dolgorae Repository-Local Isolation & Scratch Configuration Template (First Impact ADR-0018)
  # Copy to `config.yaml` (gitignored) to record a machine-local scratch path convention.
  # Never store secrets, credentials, or delivery/roadmap SOT here.
  # Note: Dolgorae and its tests do not read `config.yaml`; tests always use `std::env::temp_dir()`.
  # Transient Unix domain sockets (.sock) must always bind under short (<103-byte) temp paths on macOS.
  schema: aquarium.repo-config/v1
  # Example (local workstation): /path/to/root/_scratch/dolgorae
  isolation_dir: /path/to/_scratch/dolgorae
  ```
- Append `/config.yaml` to `.gitignore`.

## 3. Adopted Task Breakdown and Dependency Order (`EPIC-040`)

Authoritative identity, ordering, dependencies, and status live in [docs/roadmap/README.md](../roadmap/README.md):

| ID | Scope | Primary Crates / Owners Touched | Depends On |
| :--- | :--- | :--- | :--- |
| `TASK-153` | Allow Opt-In Unverified Caller MCP Forwarding Across All Five Drivers | `docs/specs/README.md`, `ADR-002` §5, `ADR-005` §9, `dolgorae-spi` (`lib.rs` & test `L2683`), `dolgorae-core`, `dolgorae-mcp` (`tools.rs` & `L791`), `dolgorae-cli` (`commands.rs:324`), 5 `driver-*` `probe()` & `tests/conformance.rs`, `negative_controls.rs`, `constraint_negative_controls.rs` (`L114`, `L200`), `docs/protocol/*`, `skills/use-dolgorae/SKILL.md`, `CHANGELOG.md` | `EPIC-039` |
| `TASK-154` | Poll Past Transient macOS Zombie `EPERM` During `PGID` Teardown (`DF-V2-010`) | `dolgorae-driver-runtime/src/process.rs`, `driver-zcode-app/tests/live_zcode_constraints.rs`, `docs/protocol/drivers-v2.md` (`L826`), `docs/deferred-feedback/README.md` | `EPIC-039` |
| `TASK-155` | Relax Interaction Answer `expected_session_revision` OCC (`DF-V2-006`) | `docs/specs/README.md`, `dolgorae-core`, `dolgorae-mcp`, `dolgorae-cli`, `docs/protocol/{openapi-v2.yaml,mcp-v2.md}`, `skills/use-dolgorae/SKILL.md`, `docs/deferred-feedback/README.md` | `EPIC-039` |
| `TASK-156` | Expose Single-Turn Final Result Endpoint and Add `config.template.yaml` | `docs/specs/README.md`, `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp` (`tools.rs` & `mcp_integration.rs:362`), `dolgorae-cli`, `docs/protocol/{openapi-v2.yaml,mcp-v2.md}`, `skills/use-dolgorae/SKILL.md`, `config.template.yaml`, `.gitignore` | `TASK-153`, `TASK-155` |

> **Parallelism Note**: `TASK-153` and `TASK-155` both depend only on `EPIC-039` but overlap on `types.rs`, `tools.rs`, `crates/dolgorae-cli/src/commands.rs`, `openapi-v2.yaml`, `mcp-v2.md`, `docs/specs/README.md`, and `skills/use-dolgorae/SKILL.md`, so execute them sequentially (or coordinate shared files explicitly). `TASK-154` overlaps `TASK-153` only on `docs/protocol/drivers-v2.md` and `TASK-155` only on `docs/deferred-feedback/README.md`. `TASK-156` sequences cleanly after both `TASK-153` and `TASK-155`.

## 4. Mechanical Static Guard Traps (`tools/check_v2_guards.py`)

Every task in `EPIC-040` must pass `make test` (`test-prepare`, `test-unit`, `test-int`, `test-e2e`). Implementers must respect four mechanical guards enforced by `python3 tools/check_v2_guards.py`:

1. **`dolgorae-driver-runtime` `2,000`-Line Ceiling (`1,995 / 2,000` Today)**:
   - Only `5` production lines of headroom exist in `dolgorae-driver-runtime`. Keep `TASK-154`'s production edit in `process.rs` within **`<= 3` net production lines (`<= 1,998 / 2,000` after `cargo fmt`)**, leaving `>= 2` lines of safety margin under the `2,000`-line guard ceiling, and place all new unit tests inside `#[cfg(test)] mod tests` at the bottom of `process.rs`.
2. **Banned Terms in Non-Test Source (Including Comments!)**:
   - `tools/check_v2_guards.py` scans **all** non-`#[cfg(test)]` lines (including `//` and `///` comments and `#[cfg(feature = "test-support")]` code) in `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, and `dolgorae-driver-runtime` for:
     `codex`, `claude`, `agy`, `grok`, `acp`, `app-server`, `thread/`, `session/prompt`, `Carrier`, `ControllerKind`, `zcode`, `herdr_core`, `libproc`.
   - Never mention provider names in comments, docstrings, or error strings inside those five crates.
3. **No Production Items After `#[cfg(test)] mod`**:
   - Any non-test item placed below a top-level `#[cfg(test)] mod` block fails the guard as a line-count evasion error.
4. **D11 Correlation-Context Omission on MCP Tool Results (`ADR-003` R3-17)**:
   - Model-facing MCP tool results never expose `SessionSnapshot.context_refs`. `TurnResult` contains `TurnRecord` + `TurnAssistantOutput` (neither carries `context_refs`), preserving D11 automatically.

## 5. Verification Checklist

- `make test` passes across all four stages (`test-prepare`, `test-unit`, `test-int`, `test-e2e`) using isolated temporary directories (`std::env::temp_dir()`) without touching `~/.dolgorae` or `~/.local/bin/dolgorae`.
- `python3 tools/check_v2_guards.py` confirms `CORE GROUP TOTAL <= 22,000`, `dolgorae-driver-runtime <= 1,998 / 2,000` (after `cargo fmt`, safely below the `2,000` guard ceiling), each `driver-* <= 5,000`, and `0` banned-term or dependency violations.
- Offline fake-driver, core, API, MCP, and CLI tests confirm:
  - `require_mcp_attach_verification` omitted or `true` rejects caller `mcp_servers` on `agy-acp`, `grok-acp`, and `zcode-app` with `501 DRIVER_UNSUPPORTED`, while `false` launches, forwards `AQUARIUM_CONTEXT` into `mcpServers[].env`, applies the silent `allow` bypass rule, and reports `effective_settings.mcp_servers.evidence == "unverified"`.
  - `codex-app` and `claude-wire` still fail closed on failed caller MCP attachment even when `require_mcp_attach_verification == false`; explicit JSON `null` and non-boolean values on both HTTP and MCP fail closed with `400 BAD_REQUEST`; `GET /v2/capabilities` advertises `features.caller_mcp_attach_verification` accurately across all five drivers.
  - `poll_pgid_until_empty` polls past transient `Unknown` (`Operation not permitted`) to `Empty` within the `300 ms` settle window, returns `Unknown` when persistent, and exits immediately without oversleeping when a delayed probe returns at or past `deadline`.
  - `answer_interaction` succeeds without `409 SNAPSHOT_CONFLICT` when `Usage` / `ToolActivity` advances `session.revision` mid-card—for `expected_session_revision: Some(card_session_rev)`, `Some(card_interaction_rev)` (co-fired `activity_status_changed` SSE `id: N`), omitted, and explicit JSON `null`—rejects stale `expected_interaction_revision`, stale `session_generation`, `expected_session_revision < stored_interaction_rev` (including `0`), and `expected_session_revision > session.snapshot.revision` with `409 SNAPSHOT_CONFLICT`, and rejects negative (`-1`), string (`"5"`), float (`1.5`), boolean (`true`), and `> u64::MAX` inputs with `400 BAD_REQUEST` across both HTTP and MCP.
  - `GET /v2/sessions/{id}/turns/{turn_id}/result`, `dolgorae_turn_result`, and `dolgorae session turn-result` cover inline, spilled-artifact (`> 256 KiB` with `structured_output: null, structured_output_omitted: true` when structured output existed on HTTP, and `{ spilled: true, artifact, note }` envelope on MCP when total serialized MCP response exceeds `256 KiB`), short inline text paired with `> 256 KiB` `structured_output` (`artifact: null, structured_output: null, structured_output_omitted: true`), normal `structured_output` (`structured_output_omitted: false`), `OUTPUT_SCHEMA_MISMATCH` both with a recorded message (`schema_validation.validated == false`) and without a recorded message (`assistant_message: null`, errors in `turn.error_details.validation_errors`), `running` with a persisted mid-turn preamble (`assistant_message: null, assistant_output_pruned: false`), non-`OUTPUT_SCHEMA_MISMATCH` `failed`/`interrupted` (including an `interrupted` turn whose `turn_started` was pruned -> `assistant_message: null, assistant_output_pruned: false`), post-denial (`completed_after_denial` -> `assistant_message: null, assistant_output_pruned: false`), `TURN_FINALIZE_FAILED` (`assistant_output_pruned: false`), recent direct-completion empty turn in a session with prior pruning and a bounded earlier retained `turn_completed` (`assistant_output_pruned: false`), pruned-past-turn (including when an even older turn received a late duplicate `turn_completed` at a newer cursor -> `assistant_output_pruned: true`), and unpruned-recent-empty-turn (`assistant_output_pruned: false`) results, with `400`/`403`/`404` authorization parity and D11 `context_refs` omission.
