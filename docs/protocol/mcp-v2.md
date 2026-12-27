# Dolgorae v2 MCP Protocol Contract

`dolgorae mcp` exposes a stdio JSON-RPC 2.0 Model Context Protocol server in two
distinct security modes backed by the local `dolgorae serve` Unix socket daemon.

## 1. External Host Mode (`dolgorae mcp`)

Used by external editors, CLI hosts, or orchestrators running under the user's
local account. Authenticated to `dolgorae serve` via same-user `LOCAL_PEERCRED`.

### Exposed Tools

| Tool | Required Arguments | Description |
| --- | --- | --- |
| `dolgorae_capabilities` | _(none)_ | Probe registered drivers, models, and normative size bounds. |
| `dolgorae_role_list` | `workspace?` | List resolved Role / Persona definitions. |
| `dolgorae_session_start` | `workspace`, `driver?`, `role?`, `inline_instructions?`, `parent_session_id?`, `model?`, `effort?`, `access?`, `approval_policy?`, `output_schema?`, `allow_delegation?`, `mailbox_tools?`, `policy?`, `context_refs?`, `constraints?`, `mcp_servers?`, `require_mcp_attach_verification?` | Start a root session (`depth = 0`, or delegated child when `parent_session_id` is set) with optional `role` or `inline_instructions` (`{ name, text }`, `additionalProperties: false`, non-empty `<= 64 KiB`, mutually exclusive with `role`), opt-in `mailbox_tools` (`none`, `self_only`, `full`; non-delegating roots accept `none` or `self_only`, while delegating roots and delegated children require `full` or omitted), `SessionPolicy { max_delegation_depth (default 3, max 8), allow_actor_collaboration (default true) }`, up to `16` explicit I5 `context_refs`, optional `constraints` (`write_scope`, `read_scope`, `read_roots`, `network_access`, `non_persistent_history`, `tool_surface`, `config_isolation`, `web_search`, each `{ value, required }` with `additionalProperties: false`), optional launch-time stdio `mcp_servers` (`name`, `command`, `args?`, `env?`, `additionalProperties: false`; `env` values are never persisted or returned), and optional nullable boolean `require_mcp_attach_verification` (`type: ["boolean", "null"]`; when omitted or `null`, defaults to the selected driver's `features.caller_mcp_attach_verification` capability—`true` on `codex-app`/`claude-wire`, `false` with `effective_settings.mcp_servers.evidence = "unverified"` on `agy-acp`/`grok-acp`/`zcode-app`; explicit `true` fails with `501 DRIVER_UNSUPPORTED` on async-MCP drivers; explicit `false` forwards on async-MCP drivers while sync drivers still run their native attach check; non-boolean, non-`null` values fail with `400 BAD_REQUEST`). Returns the `SessionSnapshot` including `mailbox_tools`, `effective_settings` (with `mailbox_output_available`), `instruction_name`, and `instruction_sha256` when instructions are configured; `driver` defaults from `role` when omitted (required when using `inline_instructions`). |
| `dolgorae_session_get` | `session_id` | Return current session snapshot including `status`, `activity_status` (`{ state, blocked_kind? }`), `depth`, `policy`, `revision`, `head_cursor`, `interaction_revision`, and persisted `exit_proof` on `closed`/`failed` sessions. |
| `dolgorae_session_wait` | `session_ids`, `mode?`, `timeout_ms?`, `waiter_session_id?` | Wait for `any` or `all` target sessions to finish a turn, transition status, or deliver mailbox output (rejects cyclic wait graphs with `DELEGATION_CYCLE`). |
| `dolgorae_session_close` | `session_id` | Gracefully close a session, terminate its driver, and return the snapshot with persisted `exit_proof`. |
| `dolgorae_session_purge` | `session_id` | Permanently purge a `closed` or `failed` session's records, events, turns, interactions, mailbox messages, and unshared artifacts while preserving shared artifacts (`SNAPSHOT_CONFLICT` if non-closed or children remain; `NOT_FOUND` if missing or already purged). |
| `dolgorae_writer_lease` | `workspace`, `session_id`, `release?` | Acquire (or release when `release: true`) the optional single-writer lease on canonical `workspace` (`SNAPSHOT_CONFLICT` if already held). |
| `dolgorae_writer_transfer` | `workspace`, `from_session_id`, `to_session_id` | Atomically transfer an active workspace writer lease (`SNAPSHOT_CONFLICT` on holder mismatch). |
| `dolgorae_turn_submit` | `session_id`, `text`, `effort?`, `attachments?`, `output_schema_override?` | Submit a turn to an active session. |
| `dolgorae_turn_list` | `session_id` | List status-only turn records for a session in creation order (omitting prompt and assistant output bodies), including per-turn `denied_interactions_count`, derived `completed_after_denial` / `DENIED_INTERACTION`, and core `OUTPUT_SCHEMA_MISMATCH` errors. |
| `dolgorae_turn_get` | `session_id`, `turn_id` | Fetch a single status-only turn record (omitting prompt and assistant output bodies; `NOT_FOUND` if missing). |
| `dolgorae_turn_result` | `session_id`, `turn_id` | Fetch a single `TurnResult` (`turn` status record + bounded final post-denial `assistant_message` + conservative `assistant_output_pruned`, omitting `context_refs` under D11). Status-gated to `completed` and `failed` (`OUTPUT_SCHEMA_MISMATCH`) turns; caps `structured_output` to `null` with `structured_output_omitted: true` when `artifact` is present or serialized JSON exceeds `256 KiB`; when the total serialized `TurnResult` exceeds `256 KiB` (for example, a ~128 KiB JSON answer present in both `inline_text` and `structured_output`), returns the standard `{ spilled: true, artifact, note }` MCP spill envelope readable via `dolgorae_artifact_read`. |
| `dolgorae_turn_interrupt` | `session_id`, `turn_id` | Request interruption of an in-flight turn. |
| `dolgorae_timeline_read` | `session_id`, `page_token?`, `limit?` | Read bounded timeline items (`highest_cursor` distinct from `next_page_token`). |
| `dolgorae_interaction_answer` | `session_id`, `interaction_id`, `turn_id`, `session_generation`, `expected_interaction_revision`, `expected_session_revision?`, `decision_id`, `answers?`, `payload?` | Resolve a pending interaction with optimistic concurrency checks (`SNAPSHOT_CONFLICT` / HTTP `409` on mismatch). `expected_session_revision` (`type: ["integer", "null"], minimum: 0`) is optional and deprecated (`deprecated_since: "0.2.1"`, `replacement: expected_interaction_revision`, `removal_condition: after a released Gul version omits expected_session_revision`): omitted and explicit `null` map identically to `None`, non-`u64` inputs fail closed with `400 BAD_REQUEST`, and integer values must lie in `[stored_interaction_rev, session.snapshot.revision]` (`409 SNAPSHOT_CONFLICT` outside that range). |
| `dolgorae_mailbox_send` | `session_id`, `body`, `kind?`, `subject?`, `from_session_id?`, `artifact_ids?` | Post a durable message (`kind`: `message`, `note`, `instruction`, `result`, `alert`; default `message`; `sender_kind: "host"`) to a session's mailbox. Enforces byte size and per-bucket pending-host / per-sender non-host message count ceilings (`PAYLOAD_TOO_LARGE` with `details.limit_kind`). |
| `dolgorae_mailbox_read` | `session_id`, `after?`, `limit?` | Read durable mailbox entries strictly after cursor `after`. |
| `dolgorae_artifact_read` | `artifact_id`, `offset?`, `max_bytes?` | Read a bounded slice of an immutable artifact (default & max `65,536` bytes per MCP page; returns `{artifact_id, offset, bytes_read, next_offset, eof, encoding, content}`). |

## 2. Scoped Actor Mode (`dolgorae mcp --scoped [--mailbox-profile <full|self-only>]`)

Injected automatically into child/delegating driver sessions (`--mailbox-profile full`,
the default) or root sessions created with `mailbox_tools: "self_only"`
(`--mailbox-profile self-only`) via `McpServerInjection` under the reserved
internal server name `"dolgorae"` with `DOLGORAE_ACTOR_TOKEN` in the process
environment. Because it uses `"dolgorae"`, the MCP `allow` rule (`TASK-126`)
lets mailbox tools run under any approval policy, including `auto_deny`.

### Security and Delegation Invariants

1. **Mandatory Actor Token**: `dolgorae mcp --scoped` fails closed at startup if `DOLGORAE_ACTOR_TOKEN` is missing or empty, and sends the token as a bearer credential on every UDS request.
2. **Delegation Depth Limit (`DELEGATION_DEPTH_EXCEEDED`, HTTP `409`)**:
   - Root sessions start at `depth = 0`.
   - Every delegated child computes `depth = parent.depth + 1` along the `parent_session_id` chain.
   - `actor_delegate` is rejected with `DELEGATION_DEPTH_EXCEEDED` whenever `self.depth + 1 > SessionPolicy.max_delegation_depth` (default `3`, hard cap `8`).
3. **Cycle Detection (`DELEGATION_CYCLE`, HTTP `409`)**:
   - Rejects direct or transitive ancestor re-entry (same actor or same active `(role, workspace)` in the ancestor delegation chain).
   - Rejects cyclic wait edges (`A` waiting on `B` while `B` transitively waits on `A`).
4. **No Privilege Escalation (`FORBIDDEN_SCOPE`, HTTP `403`)**: A scoped actor cannot:
   - Spawn a child with `workspace_write` if the actor itself is `read_only`.
   - Escape its bound workspace root.
   - Read, cancel, or message sessions outside `self.root_session_id`.
   - Answer its own pending approvals, attach caller-supplied `mcp_servers`, purge sessions, or modify daemon-level configuration.
5. **Unified Mailbox Delivery Policy**:
   - **Parent <-> Direct Child**: Always allowed within the same `root_session_id` delegation tree.
   - **Same-Tree Sibling / Peer**: Allowed to any other session sharing `self.root_session_id` when `SessionPolicy.allow_actor_collaboration == true`, subject to the `256 KiB` inline cap (larger bodies spill to artifacts).
   - **Collaboration Disabled**: When `SessionPolicy.allow_actor_collaboration == false`, sibling/peer delivery is rejected with `FORBIDDEN_SCOPE` (HTTP `403`).
   - **Cross-Tree**: Always rejected with `FORBIDDEN_SCOPE` (HTTP `403`).
6. **Opaque Boundaries**: Native driver request IDs, native permission grant maps, and other sessions' actor tokens are never exposed in tool outputs.
7. **Bounded Outputs**: Standard External Host and `full` Scoped Actor tool responses respect the `256 KiB` inline cap and return `ArtifactRef` handles for larger bodies. Under `--mailbox-profile self-only` (which exposes no artifact tools and fails `/v2/artifacts` with `403 FORBIDDEN_SCOPE`), `actor_mailbox_read` and `actor_mailbox_send` never spill responses to artifacts: multi-message `actor_mailbox_read` pages are packed inline within `256 KiB` returning `next_page_token` (`"tok:<cursor>"`), and a single entry whose serialized JSON exceeds `256 KiB` omits `inline_body` (`inline_body: null`, `inline_body_omitted: true`) and truncates subjects over `256` bytes while preserving `message_id`, `cursor`, `kind`, `sender_kind`, and `next_page_token` progression. Pre-turn `> 256 KiB` spilled host notes still expand in full on Turn 1 framing, while post-turn `actor_mailbox_read` returns their `ArtifactRef` metadata.

### Exposed Scoped Tools

- **`--mailbox-profile full` (default; delegating roots and delegated children)**: exposes all 7 scoped tools below.
- **`--mailbox-profile self-only` (opt-in non-delegating roots with `mailbox_tools: "self_only"`)**: exposes only `actor_mailbox_send` (`target_session_id` optional and defaulting to self; any other target returns `FORBIDDEN_SCOPE`) and `actor_mailbox_read`. Calling any other tool or hitting non-mailbox HTTP routes with a `self_only` actor token fails closed with `FORBIDDEN_SCOPE` (HTTP `403`).

| Tool | Required Arguments | Scope & Error Rule |
| --- | --- | --- |
| `actor_delegate` | `role?`, `driver?`, `model?`, `effort?`, `access?`, `prompt`, `output_schema?` | Spawns child with `parent_session_id = self`, `depth = self.depth + 1`, `access <= self.access`. Rejects with `DELEGATION_DEPTH_EXCEEDED`, `DELEGATION_CYCLE`, or `FORBIDDEN_SCOPE`. |
| `actor_child_status` | `child_session_id` | Return child `SessionSnapshot` (including `status` and `activity_status`); allowed only when `child.parent_session_id == self` (else `FORBIDDEN_SCOPE`). |
| `actor_child_wait` | `child_session_ids`, `mode?`, `timeout_ms?` | Wait (`any` or `all`) for same-tree child/target sessions; rejects cross-tree targets (`FORBIDDEN_SCOPE`) and cyclic wait graphs (`DELEGATION_CYCLE`). |
| `actor_child_cancel` | `child_session_id` | Interrupts/closes only direct children of `self` and revokes their actor tokens (else `FORBIDDEN_SCOPE`). |
| `actor_mailbox_send` | `target_session_id` (optional in `self-only`), `body`, `kind?`, `subject?`, `artifact_ids?` | Records `sender_kind: "self"` for self-delivery and `"actor"` for peer/parent/child delivery; enforces `self_only`, parent/child, collaboration, and tree rules (`FORBIDDEN_SCOPE`) plus byte size and per-sender count ceilings (`PAYLOAD_TOO_LARGE` with `details.limit_kind`). |
| `actor_mailbox_read` | `after?`, `limit?` | Reads only `self`'s own durable mailbox (`after` accepts either decimal cursor `<N>` or `"tok:<N>"` page tokens; paginated inline `<= 256 KiB` in `self-only`). |
| `actor_artifact_read` | `artifact_id`, `offset?`, `max_bytes?` | Reads only artifacts accessible to `self.root_session_id` (else `FORBIDDEN_SCOPE`; default & max `65,536` bytes per page, returning `{artifact_id, offset, bytes_read, next_offset, eof, encoding, content}`). |

## 3. Correlation Context Boundary (`ADR-003`)

- **No ambient `AQUARIUM_CONTEXT` reading (D13)**: `dolgorae mcp` never reads
  `AQUARIUM_CONTEXT` from its launch or process environment. Root sessions
  started through `dolgorae_session_start` carry references only when the caller
  passes explicit `context_refs`. Delegated children started through
  `dolgorae_session_start` with `parent_session_id` or through Scoped Actor
  `actor_delegate` inherit their parent's stored non-Dolgorae `context_refs`
  server-side from SQLite.
- **1:1 `SessionSnapshot.context_refs` parity (`ADR-006` Decision 4, amending
  `ADR-003` D11 / R3-17)**: Both External Host and Scoped Actor MCP session and
  wait tools (`dolgorae_session_start`, `dolgorae_session_get`,
  `dolgorae_session_wait`, `dolgorae_session_close`, `actor_delegate`,
  `actor_child_status`, `actor_child_wait`, and `actor_child_cancel`) return
  full `SessionSnapshot` objects—including `context_refs`—identically to HTTP
  `/v2/sessions*` and CLI `dolgorae session *`, alongside additive
  `activity_status` (`{ state, blocked_kind? }`). `ADR-003` D11 remains
  enforced on Dolgorae-authored inputs and direct provider requests (prompts,
  role instructions, digests, idempotency keys, and Dolgorae-initiated provider
  API requests never carry correlation references), and `dolgorae_turn_result`
  continues omitting `context_refs`. **Disclosure**: Scoped Actor MCP tool
  results returned to a provider CLI now include `SessionSnapshot.context_refs`
  in `content[].text` and may be forwarded by that provider CLI to its model
  API. `ADR-003` D13 remains strictly enforced (`dolgorae mcp` never reads
  ambient `AQUARIUM_CONTEXT`).

## 4. Canonical Error Code Mapping

MCP tool errors mirror the HTTP status and `error.code` contract from
`docs/specs/README.md` and `docs/protocol/openapi-v2.yaml` verbatim:

| Error Code | HTTP Status | Meaning |
| --- | --- | --- |
| `BAD_REQUEST` | `400` | Invalid arguments, invalid non-`u64` `expected_session_revision` on interaction answer, unknown `constraints`, `mcp_servers`, or `inline_instructions` fields, non-boolean, non-`null` `require_mcp_attach_verification`, supplying both `role` and `inline_instructions` (or invalid `inline_instructions` name, empty/whitespace text, `> 64 KiB` text, or missing `driver`), invalid `mailbox_tools` profile combinations (disabling/downgrading on delegating roots or delegated children, or requesting `full` on a non-delegating root), host spoofing `from_session_id == session_id` on mailbox send, empty or whitespace-only `constraints.tool_surface.value.allowed_mcp_servers` entries, invalid `mcp_servers` entries (empty/padded/duplicate `name`, reserved `"dolgorae"`, empty `command`, invalid `env` keys), empty `turn_id`, `session_generation == 0`, contradictory `access` / `constraints.write_scope` on session creation or resume, or a conflicting per-turn `output_schema_override` on a session-scoped (`NativeSessionOnly`) session with a bound `output_schema` |
| `UNAUTHORIZED` | `401` | Peer credential mismatch or invalid `DOLGORAE_ACTOR_TOKEN` |
| `FORBIDDEN_SCOPE` | `403` | Privilege escalation, cross-tree access, disallowed sibling/peer delivery, `self_only` actor invoking non-mailbox operations or messaging another session, or scoped actor attempting to attach caller-supplied `mcp_servers` or purge a session |
| `NOT_FOUND` | `404` | Unknown role, session (including already-purged sessions), turn, interaction, or artifact |
| `SNAPSHOT_CONFLICT` | `409` | Optimistic concurrency revision or generation mismatch, or attempting to purge a non-closed session or a session with unpurged children |
| `DELEGATION_DEPTH_EXCEEDED` | `409` | `parent.depth + 1 > SessionPolicy.max_delegation_depth` |
| `DELEGATION_CYCLE` | `409` | Ancestor delegation re-entry or cyclic wait graph |
| `PAYLOAD_TOO_LARGE` | `413` | Request body `> 8 MiB`, artifact `> 64 MiB`, mailbox message body exceeding per-message byte ceiling (`details.limit_kind = "mailbox_message_bytes"`), or session mailbox reaching the pending-host or per-non-host-sender count ceiling (`details.limit_kind = "mailbox_message_count"`) |
| `DRIVER_UNAVAILABLE` | `503` | Selected driver unavailable |
| `DRIVER_UNSUPPORTED` | `501` | Selected driver or daemon configuration does not support the requested operation (such as session resume, resuming a non-persistent session, enforcing a `required: true` constraint, driver MCP injection or configured `mcp_bin_path` for `mailbox_tools: "self_only"`, or attaching a caller-declared MCP server before the first turn) |
| `INTERNAL_ERROR` | `500` | Unexpected daemon error or classified driver failure (such as `usage_billed` rejection with `details.driver_error_kind = "auth"`) |
