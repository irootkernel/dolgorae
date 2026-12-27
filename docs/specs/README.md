# Dolgorae v2 Product Specification

This document owns the externally observable behavior and semantic invariants of
Dolgorae v2.

## 1. Product Purpose

Dolgorae v2 is a local, multi-provider, durable agent actor control layer. It
runs an independent local daemon (`dolgorae serve`) over a same-user Unix domain
socket (HTTP/1.1 JSON + Server-Sent Events) and exposes a dual-mode stdio MCP
server (`dolgorae mcp`) for external hosts and delegated actors.

Dolgorae v2 leaves native model execution and provider conversation history with
Tier-1 structured CLI runtimes while owning:

- Reusable **Role / Persona** definitions (`.dolgorae/roles/*.md` and `<home>/roles/*.md`, defaulting to `~/.dolgorae/roles/*.md`).
- Unified **Session / Actor / Delegation / Mailbox** lifecycle (**Model 1-A**).
- Monotonic per-session **Cursor / Revision** event ordering and durable replay.
- Interactive **Approval & User-Input** routing with optimistic concurrency.
- Bounded inline payloads with content-addressed **Artifact** fallback.
- Local process authentication and workspace access policy enforcement.

## 2. Role and Persona Model

A **Role** is a named Markdown file with YAML frontmatter describing reusable
agent behavior:

- `name`: stable identifier.
- `driver`: preferred driver ID (e.g., `codex-app`, `claude-wire`, `agy-acp`, `grok-acp`, `zcode-app`).
- `model`, `effort`: optional model and reasoning effort defaults.
- `access`: `read_only` or `workspace_write`.
- `approval_policy`: `interactive`, `auto_deny`, or `auto_approve_scoped`.
- `output_schema`: optional JSON Schema constraining final structured output.
- Markdown body: system/developer instructions injected into the driver session.

Resolution searches project-local `.dolgorae/roles/<name>.md` before daemon-home
`<home>/roles/<name>.md` (defaulting to `~/.dolgorae/roles/<name>.md`). Callers
may override `driver`, `model`, `effort`, `access`, `approval_policy`, or
`output_schema` at session creation, and may supply `effort` or
`output_schema_override` per turn (subject to each driver's `model_scope`,
`effort_scope`, and per-turn `output_schema_override` support in
[Section 9](#9-output-schema-and-approval-policy) and
[Section 11.1](#111-structured-capabilities-and-per-driver-feature-list)).

## 3. Unified Session, Actor, Delegation, and Mailbox (1-A)

Every managed execution unit is a **Session** (actor instance) backed by one
driver process and bound to a `root_session_id`:

- A **Root Session** is started by an external caller (CLI, HTTP/SSE client, or External Host MCP), with `parent_session_id = null`, `root_session_id = session_id`, and `depth = 0`.
- A **Child Actor** is a Session created via delegation from a parent Session (`parent_session_id` set, `root_session_id` inherited from parent). It inherits workspace scoping constraints and never receives privileges exceeding its parent's `access` grant.
- **Scoped MCP Injection**: When delegation is permitted, Dolgorae injects a stdio MCP server (`dolgorae mcp --scoped`) carrying a per-actor bearer token (`DOLGORAE_ACTOR_TOKEN`). All delegation, mailbox, and artifact calls from that child are authenticated to that actor's scope.

### 3.1 Session Policy, Delegation Depth, and Cycle Detection (Invariant 4)

Every root session carries a `SessionPolicy` inherited by all descendant actors
in its session tree:

- `max_delegation_depth: u8` — default `3`, configurable at root session creation between `0` and a hard cap of `8`.
- `allow_actor_collaboration: bool` — default `true`. Controls whether sibling/peer actors sharing the same `root_session_id` tree may message each other directly.

Depth and cycle enforcement rules:

1. **Depth Calculation**:
   - Root / externally spawned sessions have `depth = 0`.
   - Every delegated child computes `depth = parent.depth + 1` strictly along the `parent_session_id` ancestor chain.
   - Any delegation attempt whose resulting `depth > SessionPolicy.max_delegation_depth` is rejected with HTTP `409 Conflict` and error code `DELEGATION_DEPTH_EXCEEDED`.
2. **Cycle Detection**:
   - **Ancestor re-entry**: A session MUST NOT delegate to itself or re-enter an active ancestor `(role_or_instruction_name, workspace)` delegation along its `parent_session_id` chain (role names and inline instruction names share one namespace).
   - **Cyclic wait graph**: Any wait/join operation that would introduce a cycle in the active delegation wait graph (`A` waiting on `B` while `B` transitively waits on `A`) MUST be rejected.
   - Both cycle violations fail closed with HTTP `409 Conflict` and error code `DELEGATION_CYCLE`.

### 3.2 Unified Mailbox Delivery Rules

Each session has a durable, ordered mailbox (`POST /v2/sessions/{id}/mailbox`,
`GET /v2/sessions/{id}/mailbox`, and scoped MCP `actor_mailbox_send` /
`actor_mailbox_read`). Every actor is a Session linked via `parent_session_id`
under one `root_session_id` delegation tree. Mailbox deliveries append to the
target session's event log and wake waiting turns or subscribers.

Authorization rules for scoped actor delivery (`actor_mailbox_send`):

1. **Parent <-> Direct Child**: Always allowed within the same `root_session_id` tree.
2. **Same-Tree Sibling / Peer Delivery**: Allowed to any other session sharing the same `root_session_id` delegation tree when `SessionPolicy.allow_actor_collaboration == true`, subject to the `256 KiB` inline bound (oversized bodies spill to immutable artifacts).
3. **Collaboration Disabled**: When `SessionPolicy.allow_actor_collaboration == false`, only parent <-> direct child delivery is allowed; sibling/peer delivery is rejected with HTTP `403 Forbidden` (`FORBIDDEN_SCOPE`).
4. **Cross-Tree Rejection**: Delivery to any session outside `self.root_session_id` is always rejected with HTTP `403 Forbidden` (`FORBIDDEN_SCOPE`).
5. **`self_only` Mailbox Profile**: When a non-delegating root session opts into `mailbox_tools: "self_only"`, its scoped actor token may only read and post to its own mailbox (`self.session_id`); cross-session mailbox access and all non-mailbox operations fail closed with HTTP `403 Forbidden` (`FORBIDDEN_SCOPE`).
8. **Sender Attribution and Bounds**: Every mailbox message carries a `kind` (`message`, `note`, `instruction`, `result`, `alert`; default `message`) and `sender_kind` (`host`, `self`, `actor`). External Host callers cannot pass `from_session_id == session_id` (`400 BAD_REQUEST`). Messages exceeding the per-message byte ceiling (default `1 MiB`), undelivered External Host pending count ceiling (default `256`; post-Turn-1 host messages stay bounded within `256`), or per-sender non-host (`self` or individual peer/child `actor`) count ceiling (default `256`) fail closed with HTTP `413 Payload Too Large` (`PAYLOAD_TOO_LARGE` with `details.limit_kind`).

### 3.3 Session Wait / Join (`wait_sessions`)

Callers and parent actors may wait for one or more target sessions to reach a
terminal turn outcome, status transition (`idle`/`closed`/`failed`), or mailbox
delivery (`POST /v2/sessions/wait`, External MCP `dolgorae_session_wait`, Scoped
MCP `actor_child_wait`):

- Supports `mode: "any" | "all"` and bounded `timeout_ms`.
- If a waiter session (`waiter_session_id`) is supplied, registering wait edges
  performs DFS cycle detection over the active wait graph BEFORE blocking; any
  cycle fails closed with HTTP `409 Conflict` (`DELEGATION_CYCLE`). Wait edges
  are released deterministically on completion, timeout, or cancellation.
- In Scoped Actor Mode (`actor_child_wait`), targets MUST belong to the caller's
  `root_session_id` tree (cross-tree targets fail with `403 FORBIDDEN_SCOPE`).

### 3.4 Optional Workspace Single-Writer Lease

To coordinate multi-actor edits safely within one repository, Dolgorae exposes
an optional single-writer lease keyed by canonicalized `workspace` path
(`POST /v2/workspaces/lease`, `POST /v2/workspaces/lease/transfer`,
`DELETE /v2/workspaces/lease`, and External MCP `dolgorae_writer_lease` /
`dolgorae_writer_transfer`):

- When a workspace holds an active writer lease for `holder_session_id`, any
  other session attempting to start or resume with `access: workspace_write` on
  that canonical workspace is rejected with HTTP `409 Conflict`
  (`SNAPSHOT_CONFLICT`). Read-only sessions remain unrestricted.
- Leases transfer atomically via `transfer` (requiring `from_session_id`,
  rejecting holder mismatch with `409 SNAPSHOT_CONFLICT`) and are automatically
  released when the holder session closes or fails.

### 3.5 Active Turn, `session_generation`, and Child Interaction Authority

- **Single Active Turn**: Each session executes at most one in-flight turn at a
  time. Submitting a turn while `active_turn_id` is set fails with HTTP `409
  Conflict` (`SNAPSHOT_CONFLICT`).
- **`session_generation` Rules**: Starts at `1` on session creation and
  increments by `+1` on `resume`, failed active-session `resume` rollback,
  daemon restart recovery (`interrupted_unknown`), or driver crash recovery.
  When `resume` fails after closing an active live driver handle, core rolls
  back lifecycle `status` to `idle`, increments `session_generation` by `+1`,
  expires prior pending interactions (`reason: "resume_failed"`), revokes
  active actor tokens, releases held writer leases, and emits
  `session_recovered` (`reason: "resume_failed"`). Whenever
  `session_generation` advances, all pending interactions from older
  generations are marked `expired`, and any answer referencing an older
  generation fails with HTTP `409 Conflict` (`SNAPSHOT_CONFLICT`).
- **Child Interaction Authority**: External Host callers (CLI, HTTP/SSE,
  External Host MCP) may answer pending interactions on any session (root or
  child). Scoped Actors MUST NEVER answer their own or any child's pending
  interactions (`403 FORBIDDEN_SCOPE`); child approvals either propagate to
  external host subscribers via SSE or resolve automatically via the child's
  `approval_policy`.
- **Role Trust Boundary**: Workspace `.dolgorae/roles/*.md` files are untrusted
  inputs bounded to `64 KiB` each. Frontmatter `driver`/`access` fields are
  treated as defaults bounded by caller authority and MUST NEVER escalate a
  scoped actor's `access` beyond its parent grant (`403 FORBIDDEN_SCOPE`).

## 4. Independent Daemon and Local Authentication

- **Default home and dedicated instances (`ADR-002` Amendment 3)**: The default per-user home is fixed at `~/.dolgorae` (`~/.dolgorae/run/dolgorae.lock`, `~/.dolgorae/run/dolgorae.sock`, `~/.dolgorae/state.db`, `~/.dolgorae/artifacts/`). A consumer (such as Haeryong) may run a separate same-user daemon instance by passing explicit `--home` (or `DOLGORAE_HOME`) and `--socket` (or `DOLGORAE_SOCKET`) paths; every security, locking, and permission invariant below applies identically to that instance's home and socket paths.
- `dolgorae serve` acquires an exclusive lock file (`<home>/run/dolgorae.lock`, defaulting to `~/.dolgorae/run/dolgorae.lock`) BEFORE opening `state.db` or running startup recovery, refusing duplicate daemons for the same home without disturbing live sessions. It refuses to start if `<home>` or `<home>/run` has permissions looser than `0700`, is not owned by the daemon UID, or if the socket path is a symlink.
- `dolgorae serve` binds a Unix domain socket at `<socket>` (defaulting to `<home>/run/dolgorae.sock`) with `0600` permissions inside a `0700` directory, and unlinks the socket on clean shutdown only when its inode matches the bound socket.
- Every incoming UDS connection is authenticated via OS peer credentials (`LOCAL_PEERCRED` / `tokio::net::UnixStream::peer_cred()`); connections whose effective UID does not match the daemon UID are rejected before request dispatch.
- Scoped Actor MCP bridges authenticate actor-scoped daemon requests with the single-actor token issued at session launch.
- **Threat Model & Child Discovery**: Any process running as the same OS user passes `LOCAL_PEERCRED` and is treated as `ExternalHost` when no bearer token is sent. Scoped actor tokens constrain the MCP tool path (preventing accidental privilege escalation, cross-tree reads, or self-approval via MCP tools), while OS-level sandboxing remains the hard security boundary against malicious same-UID code. External hosts discover delegated child sessions via `GET /v2/sessions?root_session_id=<id>` and subscribe to each child's SSE stream to observe and answer child approvals.
- **Session IDs Are Not Secrets**: A `session_id` (and any `aq:dolgorae:session:*` or `aq:dolgorae:root-session:*` correlation reference carrying it) is a public local identifier, not a credential. An agent running without an OS sandbox as the same OS user can already inspect, message, submit turns to, or close its own session directly over the local Unix domain socket via `LOCAL_PEERCRED` regardless of whether `AQUARIUM_CONTEXT` exposes its `session_id`; `DOLGORAE_ACTOR_TOKEN` never enters a provider's environment.

## 5. Cursor, Revision, and Pagination Semantics

- **Cursor**: Canonical unsigned 64-bit decimal ASCII string (`"0"`, `"1"`, `"42"`, ...), with no leading zeros (except `"0"`) and no sign prefix. Cursors are strictly numerically ordered.
- **Revision**: Each session maintains a monotonic `revision: u64` incremented on every durable state transition or timeline item append.
- **Stamp Invariant**: Every session snapshot exposes `revision`, `head_cursor`, and `interaction_revision` such that:
  - `head_cursor == decimal(revision)`
  - `interaction_revision <= revision`
- **Timeline Pagination**: Timeline responses return `highest_cursor` (the numeric decimal cursor of the newest timeline item) as a field **separate** from `next_page_token` (opaque pagination token for older/additional pages). Clients use `highest_cursor` for stream baselines and never treat `next_page_token` as a cursor.

## 6. Server-Sent Events (SSE), Durability, and Retention Contract

`GET /v2/sessions/{id}/events` streams `text/event-stream` frames:

- **Durable vs. Ephemeral Events**:
  - **Durable, cursor-advancing events** are persisted in SQLite `session_events`, increment `revision`, and carry `id: <cursor>` (`session_created`, `session_resumed`, `session_recovered`, `session_closed`, `turn_started`, `assistant_message`, `tool_activity` for `started`/`completed`/`failed`, `interaction_requested`, `interaction_resolved`, `interaction_expired`, `usage`, `turn_completed`, `mailbox_received`, `error`, `activity_status_changed`).
  - **Ephemeral live-only events** (`text_delta`, `tool_delta`, `heartbeat`) are broadcast to live SSE subscribers WITHOUT an `id:` line, are NOT persisted in SQLite, and do NOT increment `revision`. Reconnecting clients recover final outputs from durable `assistant_message` and `turn_completed` records without per-token SQLite write amplification.
- Reconnection via `Last-Event-ID: <cursor>` (or query `?after=<cursor>`) is **strictly exclusive** (`event_cursor > after`) and replays from the durable SQLite event log before switching to live delivery.
- **Retention Window & Gap / Expiration Signaling**: Each session retains up to `max_retained_events_per_session` durable events (default `10,000`, configurable for storage bounding and testing) and records `earliest_retained_cursor` atomically when older events are pruned. If the requested `Last-Event-ID` falls behind the retained window (`earliest_retained_cursor > 0 && after + 1 < earliest_retained_cursor`), exceeds the current revision (`after > revision`), or cannot be replayed contiguously, the server MUST emit an explicit `event: refresh_required` frame containing a structured refresh mask (`scopes: ["session", "interaction", "timeline", "artifacts", "mailbox"]`) rather than silently skipping events.
- **Heartbeat**: Periodic `event: heartbeat` frames keep idle streams alive, carry NO `id:` line (never advancing the client's last cursor), and do not increment `revision`.

## 7. Interactions, Tolerant Reader Policy, and Optimistic Concurrency

Pending driver interactions carry structured, provider-neutral payloads inside
`InteractionKind` (discriminated by `kind`):

- `command_approval`: `{ command: [argv...], cwd?, reason? }`
- `file_change_approval`: `{ changes: [{ path, move_path?, kind, unified_diff? }], reason? }`
- `permission_request`: `{ permissions: [label...], reason? }` (human-readable labels only; native permission grant objects stay driver-side)
- `user_question`: `{ questions: [{ id, header?, question, options: [{ label, description? }], allows_other, is_secret }] }` (`id` keys `answers`)
- `mcp_elicitation`: `{ server_name, message, requested_schema? }`
- `unsupported`: `{ original_kind, reason?, payload }`

**Tolerant Reader Policy**: SPI and API deserializers ignore unrecognized fields
and are **strict on known tags, tolerant on unknown tags**, with one deliberate
fail-closed exception: `SessionConstraints` and `Constraint<T>` reject unknown
fields with `400 BAD_REQUEST` so unrecognized or misspelled constraint names are
never silently accepted (Section 13.1). Unrecognized `InteractionKind` or
`NormalizedEvent` tags deserialize cleanly to `unsupported` / `unknown` without
failing, whereas a recognized tag with missing or malformed required fields
fails deserialization explicitly.

Persisted interaction records additionally carry:

- `interaction_id` (opaque string; native wire IDs remain driver-internal)
- `turn_id` (non-empty string)
- `session_generation` (`u64`, strictly `>= 1`)
- `interaction_revision` (`u64`)
- `session_revision` (`u64`)
- `decisions[]` (opaque `decision_id`, human `label`, semantic `kind`)
- `protected` (boolean indicating sensitive/secret input or protected approval)
- `response_schema` (optional JSON Schema)
- `max_response_bytes` (optional `usize`; `null` means the runtime default inline ceiling of `256 KiB`)

Answering an interaction (`POST /v2/sessions/{id}/interactions/{interaction_id}/answer`) requires echoing `turn_id`, `session_generation`, `expected_interaction_revision`, and `decision_id`. `expected_session_revision` is optional and deprecated (`deprecated_since: "0.2.1"`, `replacement: expected_interaction_revision`, `removal_condition: after a released Gul version omits expected_session_revision`). Both omitting `expected_session_revision` and passing explicit JSON `null` deserialize identically to `None` on HTTP and MCP, while invalid non-`u64` inputs (such as `-1`, `"5"`, `1.5`, `true`, or integers `> u64::MAX`), empty `turn_id`, `session_generation == 0`, or empty `decision_id` fail closed with HTTP `400 Bad Request` (`error.code = "BAD_REQUEST"`). Core strictly enforces `status == active`, `interaction.status == pending`, `turn_id`, `session_generation`, and `expected_interaction_revision == session.snapshot.interaction_revision`. When `expected_session_revision` is `None`, the answer proceeds once those five invariants match; when `Some(expected_srev)` is supplied, core requires `stored_interaction_rev <= expected_srev <= session.snapshot.revision` (where `stored_interaction_rev` is the answered interaction's `InteractionRecord.interaction_revision`, equal to its `interaction_requested` SSE `id:`, allowing concurrent unrelated events such as `usage` or `tool_activity` to advance `session.revision` and accepting both `InteractionRecord.session_revision` and the `interaction_requested` SSE `id:` when `activity_status_changed` co-fires) and rejects mismatches or out-of-range values with HTTP `409 Conflict` (`error.code = "SNAPSHOT_CONFLICT"`).

## 8. Payload Size Bounds and Artifact Fallback

Size ceilings are normative contract bounds enforced in `dolgorae-core` and `dolgorae-api`:

| Bound | Limit | Behavior when exceeded |
| --- | --- | --- |
| Inline payload | `256 KiB` (`262,144` bytes) | Store body as immutable content-addressed Artifact and emit an `ArtifactRef { artifact_id, sha256, media_type, byte_len }` inline |
| Single Artifact | `64 MiB` (`67,108,864` bytes) | Reject with HTTP `413 Payload Too Large` (`PAYLOAD_TOO_LARGE`) |
| Timeline Page | `4 MiB` (`4,194,304` bytes) | Truncate page cleanly and return `next_page_token` |
| HTTP Request Body | `8 MiB` (`8,388,608` bytes) | Reject with HTTP `413 Payload Too Large` (`PAYLOAD_TOO_LARGE`) |
| Mailbox Message Body | `1 MiB` (`1,048,576` bytes, default) | Reject with HTTP `413 Payload Too Large` (`details.limit_kind = "mailbox_message_bytes"`) |
| Mailbox Messages per Session | `256` messages (default) | Reject with HTTP `413 Payload Too Large` (`details.limit_kind = "mailbox_message_count"`) |

Artifacts are immutable, SHA-256 content-addressed, and readable in bounded byte slices via `GET /v2/artifacts/{artifact_id}`.

## 9. Output Schema and Approval Policy

- `approval_policy`:
  - `interactive`: surface driver approval/permission requests to callers.
  - `auto_deny`: decline interactive approval requests automatically.
  - `auto_approve_scoped`: permit workspace-scoped read/edit operations allowed by `access` while still refusing or escalating out-of-scope requests.
- `output_schema`:
  - Session-level `output_schema` is passed natively when the driver supports
    native session schema enforcement (`codex-app`, `claude-wire` via
    `--json-schema` at launch). Per-turn `output_schema_override` is passed
    natively only when the driver supports per-turn schema overrides
    (`codex-app` via `turn/start` `outputSchema`).
  - When a session or turn supplies a schema without native driver enforcement
    at that scope (any schema on `agy-acp`, `grok-acp`, or `zcode-app`, or
    per-turn `output_schema_override` on `claude-wire` when the session launched
    without a session-level `output_schema`), Dolgorae appends the effective schema
    instructions to the role or turn prompt, validates the final assistant
    output against that schema in `dolgorae-core`, reports
    `"evidence": "dolgorae_enforced"` with `native_enforcement: false` in the
    session snapshot's effective settings (never claiming
    `"provider_reported"`), and records validation failures on the turn record
    with error code `OUTPUT_SCHEMA_MISMATCH` (`TASK-128`).
    - When a turn finishes with `TurnCompleted` (`completed`), one or more
      denied interactions, and **no final assistant answer**, denial-ended
      derivation (`completed_after_denial` / `DENIED_INTERACTION`, Section
      14.1) takes precedence over missing-output `output_schema` validation
      failure.
    - Whenever a completed turn **does** produce a final assistant answer
      (regardless of whether an earlier interaction on that turn was denied),
      core validates that final answer against the effective schema and marks
      the turn failed with `OUTPUT_SCHEMA_MISMATCH` if it is invalid JSON or
      does not satisfy the schema. The pure-Rust validator in `dolgorae-core`
      checks `type` (treating finite whole-number floats such as `5.0` as
      `"integer"`), `required`, `properties`, `additionalProperties`,
      `minProperties`, `maxProperties`, `items`, `minItems`, `maxItems`,
      `uniqueItems`, `enum`, `const`, `minLength`, `maxLength`, `minimum`,
      `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, `allOf`,
      `anyOf`, `oneOf`, and `not`. Keywords outside that subset, such as
      `$ref` and `pattern`, are enforced only by drivers with native schema
      validation. Validation failure messages in
      `turn.error_details.validation_errors` include non-secret observed
      Unicode scalar string lengths, array item counts, object property counts,
      exact finite numeric values formatted from the original JSON number
      (preserving precision for integers beyond `2^53`), and `oneOf` match
      counts alongside the violated schema bound while never echoing raw string
      values (*Implementing Task: `TASK-165` / `EPIC-042`*).
  - Because `claude-wire` binds `--json-schema` at process launch, supplying a
    different per-turn `output_schema_override` on a `claude-wire` session that
    already has a session-level `output_schema` cannot replace the active
    `--json-schema`; `dolgorae-core` and `driver-claude-wire` MUST reject that
    conflicting override fail-closed with `BAD_REQUEST` before delivering the
    turn (an identical override reuses the active session schema; `TASK-116`).

## 10. Canonical Error Codes

All HTTP/SSE endpoints (`docs/protocol/openapi-v2.yaml`) and MCP tools
(`docs/protocol/mcp-v2.md`) share one canonical error code table:

| Error Code | HTTP Status | Meaning |
| --- | --- | --- |
| `BAD_REQUEST` | `400` | Malformed request body, unknown `constraints`, `mcp_servers`, or `inline_instructions` fields, non-boolean `require_mcp_attach_verification` (prior to `TASK-165`, explicit `null` also returns `400 BAD_REQUEST`; from `TASK-165`, both omitted and `null` resolve to the driver's `caller_mcp_attach_verification` capability default; *Implementing Task: `TASK-165` / `EPIC-042`*), supplying both `role` and `inline_instructions` (or invalid `inline_instructions` name, empty/whitespace text, `> 64 KiB` text, or missing `driver`), disallowed `mailbox_tools` profile combinations (`none`/`self_only` on a delegating root or child, or `full` on a non-delegating root), External Host mailbox `from_session_id == session_id` spoofing, empty or whitespace-only `constraints.tool_surface.value.allowed_mcp_servers` entries, invalid `mcp_servers` entries (empty/padded or duplicate `name`, reserved `"dolgorae"`, empty `command`, invalid `env` keys), invalid cursor, empty `turn_id`, `session_generation == 0`, contradictory `access` / `constraints.write_scope` on session creation or resume, or a conflicting per-turn `output_schema_override` on a session-scoped (`NativeSessionOnly`) session with a bound `output_schema` |
| `UNAUTHORIZED` | `401` | Peer credential mismatch or missing/invalid `DOLGORAE_ACTOR_TOKEN` |
| `FORBIDDEN_SCOPE` | `403` | Privilege escalation, workspace escape, cross-tree access, disallowed sibling mailbox delivery, `self_only` actor calling any non-mailbox route/tool or another session's mailbox, or scoped actor attempting to purge sessions or attach caller-supplied `mcp_servers` |
| `NOT_FOUND` | `404` | Unknown role, session, turn, interaction, or artifact |
| `SNAPSHOT_CONFLICT` | `409` | Optimistic concurrency mismatch on `turn_id`, `session_generation`, or revision stamps, or purging a non-closed session or a session with unpurged children |
| `DELEGATION_DEPTH_EXCEEDED` | `409` | Delegated child `depth = parent.depth + 1` exceeds `SessionPolicy.max_delegation_depth` |
| `DELEGATION_CYCLE` | `409` | Ancestor `(role_or_instruction_name, workspace)` delegation re-entry or cyclic delegation wait graph |
| `PAYLOAD_TOO_LARGE` | `413` | HTTP body `> 8 MiB`, artifact `> 64 MiB`, or mailbox message exceeding the per-message byte, undelivered External Host pending count, or per-sender non-host count ceiling (`details.limit_kind`: `"mailbox_message_bytes"` or `"mailbox_message_count"`) |
| `DRIVER_UNAVAILABLE` | `503` | Selected Tier-1 driver binary missing or failed capability probe |
| `DRIVER_UNSUPPORTED` | `501` | Selected driver or active session does not support the requested operation (such as session resume, resuming a non-persistent session, enforcing a `required: true` constraint, MCP server injection, or attaching a caller-declared MCP server before the first turn) |
| `INTERNAL_ERROR` | `500` | Unexpected local daemon/storage error or classified driver failure (such as `usage_billed` rejection with `details.driver_error_kind = "auth"`) |

Turn records (`GET /v2/sessions/{id}/turns` and `{turn_id}`, Sections 9 and 14.1) also use turn-level `error_code` values `DENIED_INTERACTION`, `OUTPUT_SCHEMA_MISMATCH`, and `TURN_FINALIZE_FAILED` without introducing separate HTTP status codes.

## 11. Unified Driver Contract, Capabilities, Invariants, and Errors

This section defines the provider-neutral driver contract settled in `ADR-002`
and grounded in the live CLI characterization in `docs/protocol/drivers-v2.md`.
Unimplemented behaviors below name their implementing roadmap Tasks.

### 11.1 Structured Capabilities and Per-Driver Feature List

*Implementing Tasks: `TASK-110` (SPI, core, API, and Codex), `TASK-113` (Agy),
`TASK-116` (Claude), `TASK-124` (qualified version list skeleton), `TASK-127` /
`TASK-114` / `TASK-117` (live version qualification), `TASK-153` / `TASK-165`
(`caller_mcp_attach_verification` and capability-aware default), `TASK-123`
(removal of deprecated boolean flags).*

Structured driver and session capabilities replace the flat boolean capability
flags from Stage 1:

- **Driver-level and session-level capabilities**: `probe()` advertises driver
  capabilities, while handshake and session start/resume update session-level
  capabilities from what the provider advertises dynamically (for example, Agy
  advertises `agentCapabilities.sessionCapabilities` during `initialize` and
  returns per-session `models`, `modes`, `configOptions`, and
  `_meta.antigravity.tier` in `session/new`).
- **Per-driver feature list**: Each driver declares structured support for:
  - `output_schema` and per-turn `output_schema_override`: reported via
    `OutputSchemaSupport` (`native_per_turn`, `native_session_only`,
    `prompt_validated`, or `unknown` for unobserved/unported drivers). Native
    per-session and per-turn `outputSchema` (`codex-app`); native launch/session-scoped
    `--json-schema` only, with per-turn `output_schema_override` using prompt
    instructions plus `dolgorae-core` validation when no session-level schema
    is bound and failing closed with `BAD_REQUEST` if it conflicts with an
    already-bound session `--json-schema` as in Section 9 (`claude-wire`,
    `TASK-116`); prompt instructions plus `dolgorae-core` validation at both
    scopes (`agy-acp`, `grok-acp`, and `zcode-app`).
  - `model_scope` and `effort_scope`: `per_turn`, `session`, `unsupported`, or
    `unknown` (the default for unobserved/unported drivers):
    - `codex-app`: `model_scope = per_turn` (also accepted at `thread/start`
      and `thread/resume`), `effort_scope = per_turn` (`turn/start`, with
      `reasoningEffort` default returned on `thread/start`).
    - `claude-wire`: `model_scope = session` (`--model` at launch and
      `control_request` `set_model` mid-session), `effort_scope = session`
      (launch-only `--effort`; no per-turn effort override on `user` NDJSON).
    - `agy-acp`: `model_scope = session` (`session/set_model` /
      `session/set_config_option`), `effort_scope = session` (`thought_level`
      persists across turns in the session).
    - `grok-acp`: `model_scope = session` (`session/set_model`),
      `effort_scope = session` (`reasoning_effort` through
      `session/set_config_option`).
    - `zcode-app`: `model_scope = session` (`session/create` and
      `session/setModel`), `effort_scope = session` (`session/setThoughtLevel`).
    When a caller requests a per-turn effort that the active driver cannot
    apply, the engine reports it as not applied without failing the turn and
    without dropping it silently (`TASK-110`, `TASK-113`, `TASK-116`).
  - `resume`: whether the driver/session supports resuming a prior provider
    session. The engine checks resume support before calling the driver
    (`TASK-110`).
  - `non_persistent_history`: native on `codex-app` (`ephemeral: true`, where
    sub-agent startup fails) and `claude-wire` (`--no-session-persistence`);
    unsupported on `agy-acp`, `grok-acp`, and `zcode-app` (`TASK-124`, `TASK-133`, `TASK-134`,
    `TASK-146`, `TASK-149`).
  - `read_roots`: whether the driver can attach extra read-only directories
    (`claude-wire` and `agy-acp` attach paths via `--add-dir`, `zcode-app` via
    `additionalDirectories`, and all three rely on
    driver-side denial of observed write prompts as qualified in Section 13.4;
    absent natively on `codex-app` `0.172.0` `thread/start` and `grok-acp` `2.0.21`
    `agent stdio`, following the `required` rule unless an OS-enforced mechanism
    exists; `TASK-135`, `TASK-133`, `TASK-134`, `TASK-146`, `TASK-150`).
  - `web_tool_mode`: whether each provider's web tool only searches or can also
    fetch arbitrary addresses (`claude-wire` `WebSearch` is search-only while
    `WebFetch` is a separate tool removed by `--restricted` by default unless
    `--tools` re-adds it, with live arbitrary-URL `WebFetch` invocations and
    payloads `unobserved` in `docs/protocol/drivers-v2.md` row 18; `agy-acp`
    `search_web` is search-only and cannot be removed; `codex-app` `0.172.0`
    `webSearch` is `search_and_fetch`, live-verified in `TASK-127` to perform
    both `search` and direct `openPage` fetches of arbitrary URLs; `grok-acp`
    `2.0.21` reports `unknown`; `zcode-app` `WebSearch` is search-only, and its
    separate `WebFetch` tool asks for approval, except for ZCode's built-in list of
    documentation sites; `TASK-136`, `TASK-127`, `TASK-133`, `TASK-134`, `TASK-146`,
    `TASK-149`).
  - `workspace_file_deletion`: whether the provider can delete workspace files
    natively (`true` on `codex-app` via `apply_patch`; `false` on `claude-wire`,
    `agy-acp`, `grok-acp`, and `zcode-app`, which have no native file-delete tool;
    `TASK-110`, `TASK-113`, `TASK-116`, `TASK-146`, `TASK-149`).
  - `caller_mcp_attach_verification`: whether the driver synchronously verifies
    caller-declared `mcp_servers` attachment before a turn runs (`true` on
    `codex-app` and `claude-wire`; `false` on `agy-acp`, `grok-acp`, and
    `zcode-app`; `TASK-153`). From `TASK-165` (`EPIC-042`, `ADR-006` Decision
    3), omitting `require_mcp_attach_verification` (or passing JSON `null`)
    defaults to this capability flag (`true` on `codex-app` and `claude-wire`;
    `false` with `effective_settings.mcp_servers.evidence = "unverified"` on
    `agy-acp`, `grok-acp`, and `zcode-app`), while explicit `true` continues to
    fail closed with `501 DRIVER_UNSUPPORTED` on drivers where this flag is
    `false` (Section 13.6; *Implementing Task: `TASK-165` / `EPIC-042`*).
  - `minimum_version`: optional minimum verified provider CLI version string
    (strict `MAJOR.MINOR.PATCH` floor; `null` until end-to-end live driver
    verification passes; `DriverBinaryIdentity.qualified` is `true` when the
    observed CLI version is strict 3-part SemVer `>= minimum_version`,
    rejecting pre-release and build suffixes; current floors: `codex-app`
    `"0.179.0"`, `agy-acp` `"1.6.2"`, `claude-wire` `"2.1.356"`, `grok-acp`
    `"2.0.21"`, and `zcode-app` `"0.18.4"`).

### 11.2 Driver Invariants

*Implementing Tasks: `TASK-110` (SPI/core/Codex), `TASK-111` (shared
conformance suite in `dolgorae-driver-runtime` `test-support`), `TASK-113`
(Agy), `TASK-116` (Claude).*

Every Tier-1 driver MUST hold these invariants:

1. **Interrupt invariant**: A host turn interrupt ends the active turn with
   `turn_completed` (`status = interrupted`) while keeping the session usable
   for later turns. On `claude-wire`, `result`
   (`subtype: "error_during_execution"`) maps to `interrupted` specifically
   when answering an explicit host `interrupt` control request, never for
   unrelated execution errors.
2. **Process-exit ordering invariant**: An unexpected provider process exit or
   stdout EOF closes any open turn (`turn_completed` with `status = failed`)
   **before** emitting `session_closed`.
3. **Failed submission invariant**: When a turn submission fails before
   delivery to the provider process OR the provider synchronously rejects the
   turn-submission request (for example, Codex `turn/start` returning a
   JSON-RPC error), the driver and core MUST emit no `turn_started` event and
   MUST release the active-turn reservation. Distinguish two other failure
   cases explicitly:
   - **Ambiguous submission timeout** (request written to the provider, but
     acceptance is unknown): emit no fabricated `turn_completed`, surface a
     classified `timeout` error, and route to session error/recovery handling.
   - **Post-start failure** (failure occurring after the provider accepted the
     turn and `turn_started` was emitted): close the started turn cleanly with
     `turn_completed` (`status = failed`).
4. **Single active turn invariant**: Submitting a second turn while a turn is
   active never overwrites the in-flight turn (`409 SNAPSHOT_CONFLICT`).
5. **Denial-completed turn reporting**: When a provider finishes a turn after a
   denied interaction without returning a provider error (such as Agy
   `stopReason: "end_turn"` with no `agent_message_chunk`, Codex `decline`,
   Claude `deny` with `interrupt: false`, or Grok `stopReason: "cancelled"`
   without explicit host cancellation), the driver reports `turn_completed`
   with `status = completed`, not `failed`. Core alone derives denial-ended
   turn status (Section 14.1).

### 11.3 Driver Error Classification and `native_code`

*Implementing Tasks: `TASK-110` (SPI/core/Codex), `TASK-113` (Agy), `TASK-116`
(Claude).*

Drivers classify provider and runtime failures into normalized driver error
codes while always preserving the provider's original `native_code` when
present:

- Classified categories: `auth`, `quota`, `rate_limit`, `invalid_config`,
  `protocol`, `timeout`, `process_exit`, and a generic fallback code
  (`provider_error_unknown`) for provider signals not yet observed live.
- Account-disturbing fault signals that were not provoked live in `TASK-105`
  map through schema-declared codes where verified and fall back cleanly to
  `provider_error_unknown` with `native_code` preserved when an unseen signal
  arrives.

### 11.4 Public Contract Evolution (Additive, Deprecate, Remove)

*Implementing Tasks: `TASK-110` (adds replacement fields and marks old booleans
deprecated), `TASK-123` / `EPIC-033` (removes deprecated capability fields).*

- Every public API, MCP, and SPI schema evolution is additive first; existing
  fields stay populated alongside their replacements.
- Each deprecated field documents `deprecated_since` (Dolgorae version),
  `replacement` (canonical field path), and `removal_condition` (a consumer
  milestone condition, never a calendar date).
- A deprecated field is removed only after its `removal_condition` is verified.
  Specifically, the deprecated boolean capability fields from `TASK-110` may be
  removed in `TASK-123` (`EPIC-033`) only after confirming that a released Gul
  version reads their replacements.

## 12. Session Activity Status

*Implementing Tasks: `TASK-119` (core derivation and restart recovery),
`TASK-120` (API snapshot, SSE transition event, MCP, and CLI), `TASK-121`
(cross-driver parity verification).*

Each session exposes a provider-neutral `activity_status` adopted as Dolgorae's
own contract vocabulary (core, API, and MCP source never name `herdr-core`). It
is included additively in session snapshots, emits a durable event on every
`activity_status` transition (`TASK-120`), and is exposed through the HTTP
JSON/SSE API, MCP session tools, and CLI. It stays strictly separate from
lifecycle `status` (which remains unchanged) and introduces no terminal or PTY
path.

### 12.1 Vocabulary

- **`state`**: `idle`, `working`, `done`, `blocked`, `error`.
- **`blocked_kind`** (present only when `state == blocked`): `auth`, `quota`,
  `rate_limit`, `permission`, `question`.

### 12.2 Deterministic State Machine and Mappings

| Trigger / Condition | Resulting `activity_status` | Notes |
| --- | --- | --- |
| Fresh session created or resumed (before first turn) | `idle` | No active turn yet |
| `turn_started` | `working` | Active turn executing |
| Pending interaction (`command_approval`, `file_change_approval`, `permission_request`, `mcp_elicitation`, `unsupported`) | `blocked` (`blocked_kind = permission`) | Subject to concurrent-blocker precedence below |
| Pending interaction (`user_question`) | `blocked` (`blocked_kind = question`) | Subject to concurrent-blocker precedence below |
| Classified provider error (`auth`, `quota`, `rate_limit`) awaiting operator action | `blocked` (`blocked_kind = auth \| quota \| rate_limit`) | Transitions via re-evaluation on recovery, or `error` on terminal failure |
| Normal turn completion (`turn_completed` `completed` or `interrupted` without unrecovered error) | `done` | Persists deterministically until next `turn_started` (`working`), error (`error`), or session close; no timer expiry and never cleared by reads. When a provider reports `turn_completed` (`completed`) and core derives denial-ended turn status (`completed_after_denial` / `DENIED_INTERACTION`) in Section 14.1 turn records, `activity_status` still transitions to `done` |
| Explicit clean `session_closed` | Retains `done`, `idle`, or `error`; from `working` or `blocked` transitions to `done` | Lifecycle `status` transitions to `closed`. When closing from `working` or `blocked`, core cancels/closes any in-flight turn, expires pending interactions (`interaction_expired`), and emits the durable `activity_status` transition to `done` before `session_closed`. No further active `activity_status` transitions emit until a later resume starts at `idle` |
| Unrecovered turn or session failure (`turn_completed` `failed`, unexpected process exit, unrecovered classified error) | `error` | Cleared when a subsequent resumed/new turn enters `working` |
| Daemon restart recovery (`interrupted_unknown`) | `idle` (if no unrecovered failure) or `error` (if failed) | Prior-generation pending interactions expire (`interaction_expired`), never leaving stale `blocked` state |
| Failed active-session `resume` rollback (`session_recovered`, `reason: "resume_failed"`) | `idle` (if no unrecovered failure) or `error` (if failed) | After closing an active live driver handle, core rolls back lifecycle `status` to `idle`, increments `session_generation` by `+1`, expires prior pending interactions (`reason: "resume_failed"`), and emits `session_recovered` (`reason: "resume_failed"`) |

- **Concurrent blocking conditions and precedence**: When more than one
  blocking condition is active simultaneously on the same session (for example,
  a pending `user_question` alongside a pending `permission_request`, or a
  classified `auth`/`quota`/`rate_limit` block), `blocked_kind` follows a
  strict deterministic precedence order:
  `auth > quota > rate_limit > question > permission`. Whenever any single
  pending interaction resolves or a blocking error clears, core re-evaluates
  all remaining active blocking conditions: if any remain, `activity_status`
  stays `blocked` with the highest-precedence remaining `blocked_kind`; when
  zero blocking conditions remain, `activity_status` transitions to `error` if
  an unrecovered failure remains, else `working` if a turn is still active,
  else `done` if at least one turn completed cleanly in the session, or `idle`
  otherwise (including before any turn has run or after a cleared prior failure
  with no clean completed turn).

- **Delegated child sessions**: A parent session reports only its own activity
  status (`working` during its own turn, `done` or `idle` between its own
  turns). A child's `working` or `blocked` state is never promoted onto its
  parent; observers inspect child sessions directly via
  `GET /v2/sessions?root_session_id=<id>`.

## 13. Session Constraints, Effective Settings, and Unattended Execution

All constraints below are opt-in at session creation: a session that requests
no constraint keeps existing behavior, with the single deliberate exception of
subscription-only authentication and API-key environment removal (Section
13.2).

### 13.1 Constraint Request and Effective Settings Report

*Implementing Tasks: `TASK-124` (base constraints, effective settings, binary
identity, auth, non-persistent history on SPI/core/API/Codex), `TASK-125` (tool
surface, config isolation, web search on Codex), `TASK-126` (MCP servers and
`allow` rule), `TASK-131` (mailbox output availability), `TASK-135`
(`read_roots`), `TASK-133` (Agy), `TASK-134` (Claude).*

- **Request wire shape**: Each requested constraint uses
  `{ "value": <T>, "required": <bool> }`. Both `SessionConstraints` and each
  constraint object reject unrecognized fields (`additionalProperties: false`)
  with `400 BAD_REQUEST`, so an unsupported or misspelled constraint name is
  never silently dropped.
  - `required: true`: session creation fails before any turn runs if the active
    driver or provider cannot enforce the constraint.
  - `required: false`: if the active driver or provider cannot enforce the
    constraint, session creation proceeds and the effective setting is reported
    with `"evidence": "unverified"`; when the constraint is enforced, the
    effective setting reports its actual evidence level (`provider_reported` or
    `dolgorae_enforced`).
- **Effective settings report wire shape**: Every reported setting in the
  session snapshot uses
  `{ "value": <T | null>, "evidence": "provider_reported" | "dolgorae_enforced" | "unverified" }`.
  Unobservable capability and sandbox fields (`write_scope`, `read_scope`,
  `network_access`, `non_persistent_history`) report `"value": null` with
  `"evidence": "unverified"`, whereas configured session parameters
  (`working_directory`, `model`, `effort`, `approval_behavior`) report the
  configured value (or `null` when unset) with `"evidence": "unverified"` when
  the provider does not confirm them. `output_schema` reports
  `{ "configured": <bool>, "native_enforcement": <bool> }` with
  `provider_reported` or `dolgorae_enforced` (or `unverified` for legacy pre-v3
  rows that stored a schema without effective settings). `auth_mode` uses its
  explicit enum value `"unknown"` with `"evidence": "unverified"`
  (`{ "value": "unknown", "evidence": "unverified" }`) whenever the provider
  cannot distinguish authentication modes (Section 13.2).
- **Reported effective settings fields**:
  1. `working_directory` (`TASK-124`, `TASK-133`, `TASK-134`)
  2. `write_scope` (`"none"` for read-only / Judgment / Manager sessions, or
     `"workspace_only"` including temporary directory exclusion; evaluated
     against the provider's built-in tools and sandbox boundaries; `TASK-124`,
     `TASK-133`, `TASK-134`)
  3. `read_scope` (request values `"workspace_only"` or `"unrestricted"`;
     reported with its actual evidence level, or `"value": null` with
     `"evidence": "unverified"` when the provider cannot enforce or observe a
     bounded read scope; `TASK-124`, `TASK-135`, `TASK-133`, `TASK-134`) and
     `read_roots` (canonicalized, deduplicated extra read-only directory paths;
     reports `{ "value": [], "evidence": "dolgorae_enforced" }` when none are
     requested or `[]` is passed, the enforced canonical paths when attached
     read-only, or `{ "value": null, "evidence": "unverified" }` when requested
     under `required: false` on a driver without read-only attachment;
     `TASK-135`, `TASK-133`, `TASK-134`)
  4. `network_access` (evaluated against the provider's built-in tools and
     sandbox boundaries; `TASK-124`, `TASK-133`, `TASK-134`)
  5. `model` (`TASK-124`, `TASK-133`, `TASK-134`)
  6. `effort` (`TASK-124`, `TASK-133`, `TASK-134`)
  7. `auth_mode` (`TASK-124`, `TASK-133`, `TASK-134`)
  8. `tool_surface` (request `{ native_tools: "none" | "workspace_files" | "full", allowed_mcp_servers: string[] }`; report `{ native_tools, allowed_mcp_servers, form: "removed" | "contained" | "unrestricted" | "unknown", enforcer: "provider" | "dolgorae" | "unknown", remaining_native_tools }`, evaluated against the provider's built-in tools and sandbox boundaries; `TASK-125`, `TASK-133`, `TASK-134`)
  9. `web_search` (`bool`; `TASK-125`, `TASK-133`, `TASK-134`)
  10. `config_isolation` reported independently in two groups (`group_1` and
      `group_2`), each as `{ value, evidence }` (`TASK-125`, `TASK-133`,
      `TASK-134`). Requesting `config_isolation: { value: true, required: true }`
      enforces **Group 1 only**; Group 2 is best-effort removed where the
      provider allows and reported independently so accepted Group 2 partial
      isolation (such as Codex's `~/.codex/AGENTS.md` and skills) does not fail
      creation:
      - **Group 1 (must remove when requested)**: user hooks, plugin/connector
        tools, and user-level MCP servers (`isolated`, `hooks_removed`,
        `plugins_removed`, `user_mcp_servers_removed`, `disabled_plugin_ids`,
        `disabled_user_mcp_servers`).
      - **Group 2 (remove where provider allows, report where it does not)**:
        instruction text (including loaded `instructionSources`), memory text,
        and skill lists (`isolated`, `instructions_removed`, `memory_removed`,
        `skills_removed`, `loaded_instruction_sources`, `remaining_skills`;
        `TASK-125` on Codex applies per-thread config overrides that remove
        Group 1 and memory while leaving global instructions and skills present
        and reported in Group 2).
  11. `mcp_servers` (attached servers, tool counts, and separate factual
      metadata noting that external caller-declared MCP servers execute outside
      the provider sandbox; `TASK-126`, `TASK-133`, `TASK-134`)
  12. `mailbox_output_available` (`bool`, `{ "value": true | false, "evidence": "dolgorae_enforced" }` on v7 create/resume, or `unverified` on unresumed pre-v7 delegating/child snapshots, reporting whether Dolgorae's internal `"dolgorae"` mailbox MCP server is injected and attached for the session; `TASK-131`)
  13. `approval_behavior` (policy, MCP `allow` enforcer, and a session-wide
      `denied_interactions_count`; `TASK-124`, `TASK-126`, `TASK-133`,
      `TASK-134`)
  14. `non_persistent_history` (`TASK-124`, `TASK-133`, `TASK-134`)
  15. `driver_binary` (`path`, `sha256`, `version`, and `qualified` boolean
      comparing strict 3-part SemVer `version >= minimum_version` against the
      driver's published minimum version floor; `path` and `sha256` computed in
      `dolgorae-driver-runtime` starting `TASK-124`, inherited by Agy in
      `TASK-112` and Claude in `TASK-115`)
  16. `output_schema` enforcement (`evidence` — `provider_reported` for native
      driver enforcement or `dolgorae_enforced` for core prompt+validation —
      and `native_enforcement: bool`, as specified in Section 9; `TASK-124`,
      `TASK-128`, `TASK-133`, `TASK-134`).

### 13.2 Subscription-Only Authentication

*Implementing Tasks: `TASK-109` / `TASK-112` / `TASK-115` / `TASK-145` / `TASK-149`
(initial API-key environment scrubbing), `TASK-163` (`EPIC-042` scoped per-driver
auth-override scrubbing), `TASK-124` (Codex), `TASK-133` (Agy), `TASK-134`
(Claude), `TASK-145` / `TASK-146` (Grok), `TASK-149` / `TASK-164` (ZCode
credential boundary, fingerprint-cached `codesign`, `DOLGORAE_ZCODE_BIN`
Keychain refusal, and redacted diagnostics).*

- Authentication mode values are `subscription`, `usage_billed`,
  `login_required`, and `unknown`.
- Dolgorae supports **`subscription`** only.
- On **every** provider process spawn (including unconstrained sessions and
  session-less probes), drivers strip `DOLGORAE_ACTOR_TOKEN`, remove any
  inherited `AQUARIUM_CONTEXT` unless supplied by the session specification,
  reject `DOLGORAE_*` overrides, and strip the active provider's own
  authentication and endpoint override variables while preserving
  OS/`HOME`/`PATH`/keychain variables needed for OAuth logins. From `TASK-163`
  (`EPIC-042`, `ADR-006` Decision 1; replacing the earlier shared 7-key
  denylist across all drivers), each driver strips only its own provider
  overrides (`codex-app`: `OPENAI_API_KEY`; `claude-wire`: `ANTHROPIC_API_KEY`,
  `CLAUDE_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`,
  `CLAUDE_CODE_USE_VERTEX`, `CLAUDE_CODE_USE_FOUNDRY`; `agy-acp`:
  `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `GOOGLE_GENAI_USE_VERTEXAI`; `grok-acp`:
  `XAI_API_KEY`, `CURSOR_API_KEY`; `zcode-app`: `ZCODE_*`, `ZAI_*` variables
  containing `_OAUTH_` or ending in `_BASE_URL`, and `BIGMODEL_*_BASE_URL`)
  so unrelated provider API keys and developer runtime variables (such as
  `NODE_OPTIONS`, `VERCEL_OIDC_TOKEN`, `AI_GATEWAY_API_KEY`, `ZAI_API_KEY`, and
  `GLM_API_KEY`) remain available to child workspace commands (*Implementing
  Task: `TASK-163` / `EPIC-042`*).
- **Host-supplied provider credentials (`ADR-005`, `TASK-149`)**: the ZCode
  app-server does not log itself in and asks its host for the subscription key.
  `driver-zcode-app` is the only driver that may read a provider credential, under
  these rules:
  - It reads only `~/.zcode/v2/setting.json`, `~/.zcode/v2/credentials.json`, and
    the files of the ZCode app bundle, and never writes to `~/.zcode` or to
    macOS Keychain items.
  - It accepts only the Z.AI Individual Coding Plan login selected in ZCode, and
    exactly one matching credential entry.
  - It decrypts `enc:v2:os:` values only through the installed ZCode executable
    after a `codesign` check that pins its identifier and Team ID. The check is a
    sanity check with a TOCTOU gap, not a trust boundary. It verifies the bundle
    before the bundled provider catalog, decryption helper, or bundled launcher
    is used (*Implementing Task: `TASK-164` / `EPIC-042`*: caches a verified
    content-hashed bundle fingerprint—canonical `bundle.root` plus content
    SHA-256 digests of `executable`, `catalog`, `keyring_module`, and
    `zcode.cjs`—in memory on `ZcodeAppDriver` across `probe()`,
    `start_session()`, and `resume_session()`, recomputes those live content
    digests before every reuse, and clears the cache to `None` and runs
    `/usr/bin/codesign --verify --strict` under a `10 s` `kill_on_drop` timeout
    whenever any fingerprinted file is missing, unreadable, or modified).
    When the probe runs the bundled program and the signature check fails, it
    reports the driver as unavailable. `enc:v1:`, `enc:v2:env:`, and unknown
    `enc:` formats are refused.
  - A program named by `DOLGORAE_ZCODE_BIN` replaces only the launched command
    and runs without a signature check on that override executable. From
    `TASK-164` (*Implementing Task: `TASK-164` / `EPIC-042`*, `ADR-006` Decision
    2), setting `DOLGORAE_ZCODE_BIN` accepts only plaintext Coding Plan
    credentials (such as offline test fixtures) and refuses `enc:v2:os:` macOS
    Keychain decryption fail closed inside `read_key()` on every credential
    resolution (session start, resume, and mid-session re-authentication) before
    spawning the helper with a classified `auth` error
    (`native_code = "override_keychain_disallowed"`) and no bypass variable;
    signed custom bundles use `DOLGORAE_ZCODE_APP_BUNDLE`.
  - The credential travels only over private pipes. Dolgorae never writes it to
    `argv`, environment variables, files, logs, events, errors, SQLite, or
    artifacts. This promise does not cover ZCode's own files. ZCode keeps a log of
    its model requests under `~/.zcode`, and an error text of the provider that
    contained the key would be stored there (static, not observed).
  - The decryption helper gets a cleared environment without `spec.env` or
    correlation variables and runs under a `10 s` `kill_on_drop` timeout. Each
    failing helper step returns a fixed allowlisted error classification and
    text, and helper `stderr` / `stdout` bytes are never forwarded into errors,
    logs, or events (because no `PlanKey` exists yet when initial Keychain
    decryption fails). For the ZCode app-server subprocess, from `TASK-164`
    (*Implementing Task: `TASK-164` / `EPIC-042`*, `ADR-006` Decision 2),
    newline-framed app-server `stderr` (`<= 8 KiB` tail, discarding lines
    exceeding `64 KiB` or any text whose safe redaction cannot be assured whole)
    is scrubbed (`"<redacted>"`) against all session secrets—active and dropped
    `PlanKey` values in `KeyHolder`, `DOLGORAE_ACTOR_TOKEN`, and all non-empty
    `spec.mcp_servers[*].env` values (covering raw values, non-empty line
    components of multi-line values, and their JSON-escaped string forms)—before
    retention so startup or runtime crashes surface non-secret diagnostics
    without violating Section 13.6 secret protection.
  - The active credential is used for authentication only until the session
    closes or the provider rejects it; rejected keys stop being used for
    authentication immediately. Only the driver's own zeroizing buffers are
    overwritten on drop; copies in JSON and I/O buffers are not covered.
  - The driver removes the credential from provider text. From `TASK-164`
    (*Implementing Task: `TASK-164` / `EPIC-042`*, `ADR-006` Decision 2;
    replacing earlier blanket post-drop error withholding), `driver-zcode-app`
    retains a bounded, deduplicated, zeroizing in-memory redaction-only history
    of up to 8 rejected keys alongside the active key until session close
    (failing closed with a classified `auth` error rather than evicting if >8
    distinct keys are rejected in one session) so later provider errors, events,
    and app-server `stderr` tails scrub exact key substrings (`"<redacted>"`)
    while preserving non-secret error messages and codes.
  - A failure of the login, the signature check, or the credential ends session
    creation or resume with a classified `auth` error. When the probe already
    finds the failed signature, the daemon returns `DRIVER_UNAVAILABLE` instead.
    An unusable catalog or private file is an installation or I/O problem and keeps its own error kind.
    There is no fallback credential.
  - `auth_mode` evidence is `provider_reported`. For ZCode this means the login
    selected in ZCode's own settings plus a matching stored credential, because
    the protocol has no auth report.
- **Pre-creation check vs post-creation detection**:
  - Drivers determine `auth_mode` before session creation or resume returns
    (`codex` via `account/read`, `claude` via `claude auth status --json`,
    `agy` via `session/new` `_meta.antigravity.tier`, `grok` via
    `grok whoami --format json` and `grok about --json`, and
    `zcode` via the plan selected in ZCode's own settings) and fail with a classified
    `auth` error (`INTERNAL_ERROR` / HTTP `500`, `details.driver_error_kind = "auth"`)
    whenever the provider reports `usage_billed`.
  - On Claude (`TASK-134`), `system/init` arrives only after the first turn is
    submitted. The driver re-checks `apiKeySource` on `system/init`: if
    `usage_billed` is detected after session creation has already returned (for
    example, due to an external auth change between creation and the first
    turn), the driver and core MUST immediately fail the active turn with a
    classified `auth` error, update `auth_mode` to `usage_billed` in the
    snapshot, close the session, and refuse further turns.
  - `unknown` (`{ "value": "unknown", "evidence": "unverified" }` in effective
    settings, never `null`) is used only where the provider gives no way to
    distinguish modes (for example, ambiguous or missing Agy
    `_meta.antigravity.tier` in `TASK-133`).

### 13.3 Write Scope, Temporary Directories, Tool Surface, and Web Search

*Implementing Tasks: `TASK-124` (temp-dir exclusions on Codex), `TASK-125`
(tool surface and web search on Codex), `TASK-133` (Agy), `TASK-134` (Claude),
`TASK-150` / `TASK-164` (ZCode).*

- **`write_scope` values (`"none"` and `"workspace_only"`) and temporary
  directories**: `write_scope` supports `"none"` (blocks writes via provider
  built-in tools, including `/tmp` and `$TMPDIR`, for read-only / Judgment /
  Manager sessions) and `"workspace_only"` (confines built-in writes to the
  workspace and excludes `/tmp` and `$TMPDIR` unless inside the workspace).
  On Codex, `workspace_only` sets
  `sandbox_workspace_write.exclude_slash_tmp = true` and
  `exclude_tmpdir_env_var = true`; on Claude, `--restricted` confines file
  tools to the workspace and `--add-dir` directories; on Agy (`1.5.25`),
  `TASK-114` verified live that driver path-check denial covers ACP edit
  prompts targeting outside paths while `--sandbox` blocks outside-`$TMPDIR`
  and `read_roots` shell writes (and default-mode workspace shell writes) yet
  still permits `/tmp` and `$TMPDIR` shell writes (and user-setting-dependent
  shell network egress), so `write_scope`, `read_scope`, and `network_access`
  remain honestly `"evidence": "unverified"` (`required: true` fails creation).
- **Tool surface judged by effect**: Native tools outside the requested surface
  are either removed or contained so they cannot write outside the write scope,
  run commands, or use the network. `tool_surface`, `write_scope`, and
  `network_access` evaluate the provider's built-in tools and sandbox
  boundaries. When a `tool_surface` constraint is requested, caller-declared
  `mcp_servers` must be named in `tool_surface.allowed_mcp_servers`; once
  permitted there (or when `tool_surface` is omitted), attaching a
  caller-declared MCP server does not downgrade `tool_surface`, `write_scope`,
  or `network_access` (Section 13.6; except the `zcode-app` characterized
  `0.18.x` `toolDenylist` case below and in Sections 13.4 and 13.6). Dolgorae's auto-injected internal
  `"dolgorae"` mailbox MCP server is governed by delegation policy and
  `mailbox_tools` profile (`allow_delegation`, `parent_session_id`,
  `mailbox_tools`) rather than `tool_surface.allowed_mcp_servers`, so a
  delegated session or `self_only` session requesting `allowed_mcp_servers: []`
  still succeeds.
  - On Claude, `--restricted` removes shell/code-running tools and `WebFetch`
    by default unless `--tools` re-adds them (and leaves `WebSearch` and
    sub-agents unless `--tools` omits them); satisfaction is evaluated against
    the effective final tool list.
  - On Agy (`1.5.25`), `TASK-114` verified live that permission-prompt denial
    applies to requests reaching ACP (including `write_file`, `run_command`,
    and outside-workspace `read_file` calls propagated from child
    `invoke_subagent` runs; subagent network egress remains `unobserved`),
    while in-workspace/`--add-dir` `read`, `search_web`, and `invoke_subagent`
    start without prompts, `--sandbox` still permits `/tmp` and `$TMPDIR`
    writes, workspace-local `.agents/hooks.json` still runs under
    `--gemini-dir` isolation, and `--gemini-dir <tmp>` fails with `-32000`
    (`Auth`) when host OAuth relies on file-backed
    `~/.gemini/antigravity-cli/antigravity-oauth-token`. For
    `config_isolation: { value: true, required: false }`, `driver-agy-acp`
    attempts `--gemini-dir <tmp> --include-default-customizations=false` first
    and, only on `-32000` (`Auth`), cleans up the temporary directory and
    retries once without `--gemini-dir` while reporting both Group 1 and Group
    2 as all-`false` and `"evidence": "unverified"` (`required: true` stays
    fail-closed without retrying; residual saved user permission grants and
    file-backed OAuth isolation are tracked in `DF-V2-008`).
  - On ZCode (`0.18.4`; broadened to strict 3-part SemVer `>= 0.18.4, < 0.19.0`
    in `TASK-164` / `EPIC-042`), `driver-zcode-app` sends an exact `toolAllowlist`
    only when nothing but read and search tools remains and no MCP server is
    injected, because ZCode runs every tool that an allowlist names without asking
    for approval. When `Write`, `Edit`, or another tool that needs approval
    remains, or when the mailbox server or any caller-declared `mcp_servers` entry
    is injected, it sends a `toolDenylist` instead, which is enforced only with
    `config_isolation` on characterized `0.18.x` releases (`0.18.4` prior to
    `TASK-164`; strict SemVer `>= 0.18.4, < 0.19.0` from `TASK-164`). Across
    all patch-compatible `toolDenylist` sessions, assuming that `0.18.x` patch
    releases preserve the characterized 23-tool built-in catalog is an explicit
    bounded residual risk (`toolCount` arrives only after the first turn starts,
    cannot detect 1-for-1 same-count tool replacement, and cannot alone prove
    enforcement); on enforced isolated `toolDenylist` sessions with empty
    `mcp_servers` (`uses_denylist && is_enforced && mcp_servers.is_empty()`),
    `driver-zcode-app` runs `toolCount <= remaining.len()` as a secondary
    observed-excess check (leaving non-isolated optional sessions with user
    plugins or ambient MCP tools unaffected as `"unverified"`), while non-empty
    `mcp_servers` sessions carry the additional limitation that `toolCount`
    includes unknown external MCP tool counts so even that secondary count
    check is unavailable.
    Consequently, on characterized `zcode-app` `0.18.x` with non-empty
    `mcp_servers`, enforced (`required: true`) `tool_surface`,
    `network_access: false`, or `web_search: false` requires
    `config_isolation: { value: true, required: true }`, and enforced `write_scope`
    or `read_roots` requires both `config_isolation: { value: true, required: true }`
    and a constraint that removes `Bash` (`Agent` is removed automatically under
    `toolDenylist`, `ADR-002` Decision 5, `ADR-005` Decision 9, and `ADR-006`
    Decision 2). A prompt or role instruction starting with `/rewind` or `/fork`
    is refused with `DRIVER_UNSUPPORTED` whenever the session is read-only,
    carries a `write_scope` constraint, or carries a non-empty `read_roots`
    constraint, because ZCode would restore or delete workspace files without
    asking for approval (prior to `TASK-164`, unconstrained `workspace_write`
    sessions also refused `/rewind` and `/fork`; from `TASK-164`, unconstrained
    `workspace_write` sessions with no `write_scope` and empty `read_roots`
    allow them). ZCode
    also approves `Write` and `Edit` under `.zcode/workflow-drafts` in the
    workspace by itself, so every read-only session starts without these two
    tools.
  - Whenever remaining native tools outside the requested surface,
    prompt-bypass paths, or unverified provider boundaries (including Agy
    `1.5.25`'s prompt-free `read`/`search_web`/`invoke_subagent` and
    `/tmp`/`$TMPDIR`-permitting `--sandbox`) prevent
    guaranteeing the requested effect on provider built-in tools, the
    constraint is treated as unenforced (`required: true` fails creation;
    `required: false` reports `"evidence": "unverified"`). On `codex-app`
    `0.172.0`, `TASK-127` verified live that `functions.exec` runs in a V8
    isolate with no direct filesystem, process, or network APIs and exposes
    only mediated host tool handles, so it does not downgrade `tool_surface`.
    External side effects of caller-declared MCP servers are reported
    separately on `mcp_servers` (Section 13.6) rather than downgrading
    `tool_surface`.
- **Web search option (decoupled from `tool_surface` and `network_access`)**:
  Web search is a separate per-session option that a restricted tool surface
  leaves off unless explicitly requested. A provider that cannot remove it
  (`agy-acp` `search_web`) reports it as present via `web_search` (and lists it
  in remaining native tools), failing creation when
  `web_search: { value: false, required: true }`. When
  `web_search: { value: false, required: false }` is requested, an unremovable
  provider web search tool (`agy-acp` `search_web`) is reported via
  `web_search` and does **not** by itself mark `tool_surface` or
  `network_access` as violated or `"unverified"`.

### 13.4 Read Roots (`read_roots`) and Workspace Editing Contract

*Implementing Tasks: `TASK-135` (SPI/core/API/Codex `read_roots`), `TASK-124` /
`TASK-125` (Codex workspace-editing constraints), `TASK-133` (Agy constraints),
`TASK-134` (Claude constraints), `TASK-150` / `TASK-164` (ZCode constraints and
`0.18.x` patch qualification), `TASK-127` / `TASK-114` / `TASK-117` / `TASK-151`
(live workspace-editing verification).*

- **`read_roots`**: Extra directories attached read-only at session creation.
  Each entry must be a non-empty existing directory (empty/whitespace entries,
  missing paths, and non-directories fail creation with `400 BAD_REQUEST`);
  `dolgorae-core` canonicalizes and deduplicates the paths before driver spawn
  (preserving first-seen order) and rejects paths escaping a `ScopedActor`'s
  bound workspace with `403 FORBIDDEN_SCOPE`. Both `effective_settings.read_roots`
  and `effective_settings.read_scope` are reported with their actual evidence
  levels (`{ "value": [], "evidence": "dolgorae_enforced" }` for `read_roots`
  when omitted or empty `[]`, or `{ "value": null, "evidence": "unverified" }`
  when no bounded read scope or read-only root attachment can be enforced or
  observed).
  - **Path attachment vs write blocking**: On Claude and Agy, `--add-dir <dir>`
    expands file access to `<dir>` for both reads and writes
    (`docs/protocol/drivers-v2.md` row 19); read-only enforcement depends on
    driver-side denial of observed write approval requests targeting `<dir>`
    (`TASK-134`, `TASK-133`). On Agy `1.5.25`, `TASK-114` confirmed live
    (`AutoApproveScoped`; offline tests cover all three approval policies) that
    `--add-dir` allows prompt-free reads while driver-side `FileChangeApproval`
    hard-deny blocks native writes into `read_roots`, yet Agy exposes no native
    read-only mount flag and non-sandboxed shell commands or unisolated user
    permission grants can bypass ACP prompts, so `read_roots` stays
    `features.read_roots = false` and `"evidence": "unverified"` for non-empty
    lists.
  - On ZCode, `driver-zcode-app` attaches the directories and refuses `Write` and
    `Edit` requests into them under every approval policy. Non-empty `read_roots`
    are enforced only with `config_isolation` and without the shell and subagents.
  - Wherever a provider or driver cannot reliably block writes to attached
    `read_roots` (including `codex-app` `0.172.0`, which exposes no native
    read-only root attachment parameter on `thread/start`, or any unisolated
    bypass path), the constraint follows the `required` rule (`required: true`
    fails creation; `required: false` proceeds with `"evidence": "unverified"`).
- **Workspace editing contract**: Applies to an unattended session explicitly
  configured for workspace editing with the combined constraint set required to
  enforce its boundaries: `access = workspace_write`,
  `write_scope = workspace_only` (excluding `/tmp` and `$TMPDIR`), a restricted
  tool surface with the shell off (`web_search = false` unless requested),
  configuration isolation where needed to close user-level approval bypasses,
  `output_schema`, and scoped/automatic approval (`auto_approve_scoped` or
  provider workspace-edit approval so in-workspace edits run without a caller
  round trip). Sessions requesting `interactive` or `auto_deny` without
  workspace-editing configuration keep their normal prompting or denial
  behavior, and sessions omitting opt-in constraints (such as `write_scope =
  workspace_only`) retain provider defaults (for example, Codex allowing `/tmp`
  writes by default). Where the combined constraint set cannot guarantee that
  the active provider stays inside the workspace with the shell off (such as
  unprompted Agy tools or unisolated user settings), session creation still
  follows each individual constraint's `required` flag (Section 13.1), while
  the unattended workspace-editing guarantee holds only when every constraint
  in the workspace-editing set above (`write_scope = workspace_only`,
  restricted tool surface with the shell off, configuration isolation where
  needed, scoped/automatic approval, and `output_schema`) is actually enforced
  (`provider_reported` or `dolgorae_enforced`), regardless of whether the
  request passed `required: true` or `required: false`. If any constraint in
  that set reports `"evidence": "unverified"`, the unattended workspace-editing
  guarantee is not met (even if session creation succeeded via
  `required: false`). When every constraint in the workspace-editing set is
  enforced, the provider's built-in tools create and modify files inside the
  workspace without a caller round trip, touch nothing outside the workspace
  (with attached `read_roots` kept read-only only where write blocking is
  enforced), run with the shell off, and return a structured final output
  (native schema on Codex and Claude; prompt instructions plus core
  validation on Agy, Grok, and ZCode). Because `write_scope`, `network_access`, and
  `tool_surface` evaluate the provider's built-in tools and sandbox boundaries,
  attaching a caller-declared MCP server does **not** downgrade those effective
  settings to `"evidence": "unverified"`, fail `required: true`, or invalidate
  this built-in-tool workspace-editing guarantee (subject to the characterized
  `zcode-app` `0.18.x` `ToolList::Deny` exception in Section 13.3/13.6 where non-empty
  `mcp_servers` requires `config_isolation: { value: true, required: true }`
  for enforced `tool_surface`/`network_access: false`/`web_search: false`, plus
  `Bash` removal for enforced `write_scope`/`read_roots`); the fact that
  external MCP servers execute outside the provider sandbox on every provider
  that accepts them is reported separately as factual metadata on `mcp_servers`
  (Section 13.6).
  Wherever attached `read_roots` writes lack an explicit enforcement mechanism
  (including Claude `--restricted` with `--add-dir` unless driver-side write
  denial covers all write paths), `read_roots` follows the `required` /
  `"evidence": "unverified"` rule and is not guaranteed when `"evidence":
  "unverified"`. Native file deletion is not required and is reported
  separately in the per-driver feature list. Codex applies the configuration in
  `TASK-124` and `TASK-125` and completed live end-to-end verification on
  `codex-cli 0.172.0` in `TASK-127`; Agy wired it in `TASK-133` and verified
  unattended workspace edits, strict raw `output_schema`, and optional
  `WorkspaceFiles` `tool_surface` live on `agy 1.5.25` in `TASK-114`
  (`live_agy_04`; `write_scope`, `config_isolation`, `tool_surface`, and
  `web_search = false` remain honestly `"unverified"` on `agy 1.5.25`), and
  Claude wired it in `TASK-134` and completed live end-to-end verification on
  `claude 2.1.337` and re-verified on `claude 2.1.339` in `TASK-117` / `EPIC-030` (`live_claude_04` and full-stack manual E2E, with `write_scope`,
  `read_scope`, `read_roots`, `network_access`, `tool_surface`, `web_search`,
  `config_isolation.group_1`, `non_persistent_history`, and native
  `output_schema` enforced; `config_isolation.group_2` actively disabled via
  `--setting-sources ""` + `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` while remaining
  honestly `"unverified"` for lack of protocol-level instruction/memory
  confirmation).

### 13.5 Non-Persistent Provider History

*Implementing Tasks: `TASK-124` (SPI/core/API/Codex), `TASK-133` (Agy),
`TASK-134` (Claude).*

- Optional per-session constraint requesting that the provider persist no
  native conversation rollout on disk. Constraints apply to the requested
  session and are not implicitly inherited by delegated child actors.
- Enforced natively on Codex (`ephemeral: true`, noting sub-agent startup fails
  on ephemeral threads) and Claude (`--no-session-persistence`), and absent on
  Agy, Grok, and ZCode (following the `required` / `"evidence": "unverified"` rule).
- Resuming a session with persisted `non_persistent_history = true` fails with
  `501 DRIVER_UNSUPPORTED`. Resuming a session with an `access` override that
  contradicts its persisted `constraints.write_scope` fails with
  `400 BAD_REQUEST`.

### 13.6 Caller-Supplied MCP Servers, `allow` Rule, and Secret Protection

*Implementing Tasks: `TASK-126` (SPI/core/API/MCP/Codex), `TASK-133` (Agy),
`TASK-134` (Claude), `TASK-153` (opt-in unverified forwarding and
`DriverFeatures.caller_mcp_attach_verification`), `TASK-165` (`EPIC-042`
capability-aware `Option<bool>` smart default).*

- External-host callers may declare stdio `mcp_servers` (`name`, `command`,
  optional `args`, optional `env`, rejecting unknown fields) at session
  creation, together with optional `require_mcp_attach_verification` on both
  HTTP `POST /v2/sessions` and External Host MCP `dolgorae_session_start`. From
  `TASK-165` (`EPIC-042`, `ADR-006` Decision 3; replacing `TASK-153`'s
  strict-`true` default), `require_mcp_attach_verification` is a nullable
  boolean (`Option<bool>`) where omitting the field or passing explicit JSON
  `null` resolves to the selected driver's
  `supports_caller_mcp_attach_verification()` capability (`true` on `codex-app`
  and `claude-wire`; `false` on `agy-acp`, `grok-acp`, and `zcode-app`), while
  any non-boolean, non-`null` value fails with `400 BAD_REQUEST`. Invalid entries (empty or surrounding-whitespace `name`,
  reserved `"dolgorae"`, duplicate `name`, empty `command`, or invalid `env`
  keys; plus on `zcode-app`, names outside `[A-Za-z0-9_-]+`, containing `__`,
  or starting/ending with `_` so `mcp__<server>__<tool>` parsing stays
  unambiguous) fail with `400 BAD_REQUEST`. Scoped actors
  (`DOLGORAE_ACTOR_TOKEN`) cannot attach caller-supplied `mcp_servers`
  (`403 FORBIDDEN_SCOPE`), regardless of `require_mcp_attach_verification`.
  Caller-supplied `mcp_servers` are launch-time only and are never persisted to
  SQLite; `ResumeSessionRequest` does not replay them, so a resumed session
  retains only Dolgorae's internal `"dolgorae"` mailbox injection (when
  applicable) and reports `effective_settings.mcp_servers.value = []`. Dolgorae
  injects the session's composed `AQUARIUM_CONTEXT` into every
  `McpServerInjection.env` entry (overwriting any caller-supplied
  `AQUARIUM_CONTEXT` key).
- **Attachment verification, opt-in unverified forwarding, and sandbox
  metadata**:
  - If the driver does not support MCP injection (`!mcp_injection_supported()`),
    session creation always fails pre-spawn with `501 DRIVER_UNSUPPORTED`,
    regardless of `require_mcp_attach_verification`.
  - When `require_mcp_attach_verification` is explicitly `true` (or omitted
    prior to `TASK-165`), drivers with
    `supports_caller_mcp_attach_verification() == false` (`agy-acp`, `grok-acp`,
    `zcode-app`) fail closed pre-spawn with `501 DRIVER_UNSUPPORTED`, and any
    session whose post-handshake `effective_settings.mcp_servers.evidence` is
    `"unverified"` fails with `501 DRIVER_UNSUPPORTED` before a turn runs.
  - When `require_mcp_attach_verification` resolves to `false` (explicit
    `false`, or omitted / `null` on async-MCP drivers from `TASK-165`;
    *Implementing Task: `TASK-165` / `EPIC-042`*), drivers that support MCP
    injection without synchronous attach verification (`agy-acp`, `grok-acp`,
    `zcode-app`) launch and forward `mcp_servers`
    (including injected `AQUARIUM_CONTEXT`) onto their session-open wire
    request, reporting `effective_settings.mcp_servers.evidence = "unverified"`.
    Under `evidence == "unverified"`, the existing `AttachedMcpServer` wire
    shape (`attached: true, tool_count: 0, runs_outside_provider_sandbox: true`)
    is preserved with explicit semantics: `attached: true` means *"declared and
    forwarded at launch (attachment not synchronously verified)"*,
    `tool_count: 0` means *"unknown (not synchronously observable)"*, and
    `runs_outside_provider_sandbox: true` records that external MCP servers run
    outside the provider sandbox.
  - Observed attachment failures always remain fail-closed
    (`501 DRIVER_UNSUPPORTED`) regardless of `require_mcp_attach_verification`
    (including when `require_mcp_attach_verification: false` is passed on
    `codex-app` or `claude-wire`, which still run their native launch-time
    attachment check and report `evidence = "provider_reported"`): if the
    driver rejects attachment during launch (`DriverError::Unsupported`) or
    returns `evidence != "unverified"` (`provider_reported` /
    `dolgorae_enforced`) where any caller-declared server is missing or reports
    `attached: false`, session creation fails before a turn runs.
- **Provider-boundary constraint independence**: `write_scope`,
  `network_access`, and `tool_surface` evaluate the provider's built-in tools
  and sandbox boundaries. When `tool_surface` is requested, caller-declared
  `mcp_servers` must be listed in `tool_surface.allowed_mcp_servers` (only
  Dolgorae's internal `"dolgorae"` mailbox server is excluded); once permitted
  there (or when `tool_surface` is omitted), attaching a caller-declared MCP
  server does **not** downgrade `write_scope`, `network_access`, or
  `tool_surface` to `"evidence": "unverified"` or fail `required: true`, with
  one characterized exception on `zcode-app` `0.18.x` (`0.18.4` prior to
  `TASK-164`; `>= 0.18.4, < 0.19.0` from `TASK-164`, per `ADR-002` Decision 5,
  `ADR-005` Decision 9, and `ADR-006` Decision 2): non-empty `mcp_servers`
  switches ZCode tool filtering
  from `ToolList::Allow` to `ToolList::Deny`, so enforced (`required: true`)
  `tool_surface`, `network_access: false`, or `web_search: false` requires
  `config_isolation: { value: true, required: true }`, and enforced
  `write_scope` or `read_roots` requires both
  `config_isolation: { value: true, required: true }` and a constraint that
  removes `Bash` (`Agent` is removed automatically under `ToolList::Deny`).
- **`allow` rule**: Allows approval-only tool-call requests to caller-declared
  MCP servers and Dolgorae's own injected mailbox server (`"dolgorae"`) to
  execute under any approval policy without surfacing an interaction, reporting
  who enforces it in `effective_settings.approval_behavior.value.mcp_allow_enforcer`
  (`provider` on Claude via `--allowedTools`, `dolgorae` on Codex, Agy, Grok, and ZCode).
  Form-input elicitations (non-empty `properties` or `required` in
  `requested_schema`) and URL elicitations (`mode: "url"`) are not bypassed and
  continue through normal `approval_policy` evaluation. Undeclared ambient MCP
  servers do not match the `allow` rule and remain subject to the session's
  `approval_policy` (on Agy, where `TASK-114` confirmed live on `agy 1.5.25`
  that MCP tool calls are still identified only via flat single-underscore
  `mcp_<server>_<tool>` names without a separate server-identity field and
  `session/new` silently accepts missing MCP binaries without attach status, an
  unremoved ambient server whose name collides with a declared server or
  `"dolgorae"` or shares a `<server>_*` prefix remains a documented
  protocol-namespace residual when Group 1 `config_isolation` is not active and
  `supports_caller_mcp_attach_verification()` remains `false`). Because
  caller-supplied MCP servers execute outside the provider sandbox on every
  provider that accepts them (`docs/protocol/drivers-v2.md` row 16), `allow`
  governs approval bypass only and makes no claim of provider sandbox enforcement
  over external MCP server side effects.
- **Secret protection**: MCP `env` values MUST NEVER appear in CLI `argv`,
  durable or ephemeral events, logs (including `Debug` output and error
  messages), SQLite tables, artifacts, or session snapshots (injected via stdin
  JSON-RPC on Codex/Agy/Grok/ZCode and via `0600` files inside `0700` private temporary
  directories on Claude).

### 13.7 Extended Tool Activity Record

*Implementing Tasks: `TASK-136` (SPI/core/API/Codex, including Codex
`webSearch`), `TASK-133` (Agy), `TASK-134` (Claude).*

Additive extension to `NormalizedEvent::ToolActivity` and durable
`tool_activity` events (preserving all existing fields: `item_id`, `tool_name`,
`status`, `summary`, `command`, `exit_status`, and `paths`):

- Records `mcp_server` (for MCP calls), `tool_name`, `outcome`
  (`started | completed | failed | denied | unknown`), and RFC 3339 `timestamp`
  (driver-supplied or event `created_at`) for every durable call.
- Separates `paths_read` and `paths_written` for native file tools.
- Records `query` and deduplicated returned addresses in `urls` for web search
  where the provider exposes them (Codex `webSearch` exposes `query` and result
  or page URLs across `search`, `openPage`, and `findInPage`; Claude `WebSearch`
  exposes `input.query` and returned link titles/URLs; ZCode `WebSearch` exposes
  `query` and the URLs in its result text; Agy `search_web` exposes `query` only
  and no returned URLs).
- Records what was requested in `denied` (`{ kind, title?, requested?, reason? }`)
  for denied requests (both declined native tool items and denied interactions
  resolved by a driver or external host), omitting user answers, MCP `env`
  secrets, file diffs, and raw unsupported provider payloads. A denied
  interaction record (`item_id: "interaction:<interaction_id>"`) and any
  subsequent provider-emitted `declined` item completion record are persisted
  independently with distinct `item_id` values.

## 14. Unattended Session Records, Purge, Exit Proof, Inline Instructions, and Reinforced Mailbox

### 14.1 Turn Records, Denial-Ended Turns, and Single-Turn Final Result

*Implementing Tasks: `TASK-128` (status-only turn records across core, API, MCP, CLI) and `TASK-156` (single-turn final result endpoint across core, API, MCP, CLI).*

- Expose status-only turn records in single and list form through the API
  (`GET /v2/sessions/{session_id}/turns` and
  `GET /v2/sessions/{session_id}/turns/{turn_id}`), MCP (`dolgorae_turn_list`,
  `dolgorae_turn_get`), and CLI (`dolgorae session turns`, `dolgorae session turn-get`).
  Both single and list turn records **omit assistant output bodies** and remain
  strictly status-only so callers can reconcile turn status without loading
  assistant payloads.
- **Additive single-turn final result endpoint (`TASK-156`)**: Expose
  `GET /v2/sessions/{session_id}/turns/{turn_id}/result` (External Host MCP
  `dolgorae_turn_result`, CLI `dolgorae session turn-result <session_id> <turn_id>`)
  returning `TurnResult { session_id, revision, head_cursor, turn, assistant_message, assistant_output_pruned }`
  with `TurnAssistantOutput { cursor, created_at, item_id, inline_text, artifact, structured_output, structured_output_omitted, schema_validation }`
  in a single read transaction under unchanged SQLite `SCHEMA_VERSION = 8`:
  - **Post-denial filtering parity**: Resolves `assistant_message` via the
    shared `find_final_assistant_message_tx` helper used by
    `derive_turn_completion_tx`, so pre-denial messages
    (`assistant_cursor < max_denied_cursor`) and
    `buffered_pre_denial_only == true` messages are never returned when a
    subsequent interaction on the same turn was denied.
  - **Explicit status gating on `assistant_message`**:
    - `completed`: returns the latest post-denial `assistant_message` (or `null`
      if none was recorded).
    - `failed` with `error_code == "OUTPUT_SCHEMA_MISMATCH"`: returns the
      recorded post-denial `assistant_message` together with
      `schema_validation` (`validated: false`) when present, or `null` when no
      post-denial assistant message was recorded (validation errors appear in
      `turn.error_details.validation_errors`).
    - `running`, `completed_after_denial`, other `failed` turns (including
      `TURN_FINALIZE_FAILED`), `interrupted`, `interrupted_unknown`, and
      `unknown`: **always return `assistant_message: null`** so mid-turn
      preambles or partial/aborted text are never returned as a final answer
      (consumers needing partial or mid-turn messages read `/timeline`).
  - **`256 KiB` inline cap and `structured_output_omitted`**: Whenever
    `artifact.is_some()` OR the serialized JSON byte length of
    `structured_output` exceeds `MAX_INLINE_BYTES` (`256 KiB`),
    `structured_output` is set to `null` and `structured_output_omitted` is set
    to `true` when a non-null `structured_output` existed (`false` otherwise),
    keeping each inline field strictly within `256 KiB`. When
    `structured_output_omitted` is `true`, consumers read `artifact` via
    `GET /v2/artifacts/{artifact_id}` if present or fall back to `/timeline`
    when `artifact` is `null` (for example, a short text reply paired with an
    oversized provider-supplied `structured_output`). On MCP
    `dolgorae_turn_result`, if the total serialized `TurnResult` exceeds
    `256 KiB`, the standard `{ spilled: true, artifact, note }` MCP spill
    envelope is returned (readable via `dolgorae_artifact_read`).
  - **Conservative `assistant_output_pruned` predicate (`SCHEMA_VERSION = 8`)**:
    Returns `false` if any of the following holds: (1) `assistant_message` is
    present; (2) the turn status is ineligible to return `assistant_message`
    (`!(completed || (failed && error_code == "OUTPUT_SCHEMA_MISMATCH"))`);
    (3) `earliest_retained_cursor <= 1` (no event pruning has occurred on the
    session); (4) `session_events` retains `event_type = 'turn_started'` for
    `(session_id, turn_id)`; or (5) `session_events` retains
    `event_type = 'turn_completed'` for `(session_id, turn_id)` at cursor
    `C_target` AND a strictly earlier non-reserved turn
    (`earlier.rowid < target.rowid` in the same session) retains
    `event_type = 'turn_completed'` at cursor `C_earlier < C_target`. Returns
    `true` otherwise as a conservative indicator that an assistant output may
    have been pruned from the bounded event ring. Turns lacking both retained
    `turn_started` and a bounded earlier `turn_completed` conservatively report
    `true`; late duplicate `complete_turn` interleaving remains a documented
    residual unless `complete_turn` is made idempotent in a future change.
  - **Authorization parity and D11 `context_refs` omission**: Matches
    `GET /v2/sessions/{session_id}/turns/{turn_id}` (`authorize_self_or_direct_child`):
    rejects empty/whitespace `turn_id` with `400 BAD_REQUEST`, missing sessions
    and missing or `'reserved'` turns with `404 NOT_FOUND`, and `self_only`
    mailbox actors or unrelated scoped actors with `403 FORBIDDEN_SCOPE`.
    `TurnResult` carries no `context_refs`, preserving `ADR-003` D11
    automatically.
- Each turn record carries stored terminal status, timestamps, error details,
  `denied_interactions_count`, and `delivered_mailbox_message_ids` (Section
  14.4; ordered IDs of pending mailbox messages framed into that session's
  first-turn input, and `[]` on subsequent turns). Durable `turn_completed` SSE/timeline events preserve legacy
  `status` (raw `TurnTerminalStatus`) and `error` fields while adding
  `record_status`, `denied_interactions_count`, optional `error_code`,
  `record_error_message` (when derived error text differs from `error`), and
  `error_details`.
- **Denial-ended turn derivation and precedence**: Core marks a turn with a
  distinct denial-ended status or error code (`completed_after_denial` /
  `DENIED_INTERACTION`) **only when the provider reported `TurnCompleted`
  (`completed`)** together with one or more denied interactions on that turn
  and the absence of a final assistant answer.
  - Explicit `interrupted` or `failed` terminal statuses from the provider
    always take precedence and are never overwritten.
  - When a session uses non-native core `output_schema` validation (Section 9,
    reported in the session snapshot's effective settings with
    `"evidence": "dolgorae_enforced"` and `native_enforcement: false`),
    denial-ended derivation (`completed_after_denial` / `DENIED_INTERACTION`)
    **takes precedence** over missing-output `output_schema` validation
    failure only when **no final assistant answer** was produced. Whenever a
    completed turn **does** produce a final assistant answer (even after an
    earlier denied interaction on that turn), core validates that answer
    against the effective schema and marks the turn record failed with
    `OUTPUT_SCHEMA_MISMATCH` if validation fails.
- **Placeholder turn records (`pending-<uuid>`)**: Before calling the driver's
  `send_turn`, core reserves an active placeholder turn (`pending-<uuid>`, hidden
  from `list_turns` and returning `404 NOT_FOUND` on `get_turn` while still
  `reserved`). If a reserved turn leaves `'reserved'` before provider `turn_id`
  finalization completes (because post-`send_turn` finalization failed with
  `failed` / `error_code: "TURN_FINALIZE_FAILED"`, raced with close, fail,
  submission timeout, or resume as `interrupted`, or detached during daemon
  shutdown/recovery as `interrupted_unknown`), core clears `active_turn_id` so
  subsequent turns are not blocked and keeps the placeholder record visible on
  `list_turns` and `get_turn` with its preserved
  `delivered_mailbox_message_ids`.

### 14.2 Session Purge, Exit Proof, and Orphan-Session Discovery

*Implementing Tasks: `TASK-109` / `TASK-112` / `TASK-115` (shared runtime
records leader exit and empty PGID), `TASK-110` (`close` SPI return),
`TASK-129` (purge operation and persisted exit proof API/MCP/CLI), `TASK-138`
(`EPIC-036` `context_refs` and session list filtering, scheduled as a
prerequisite before `EPIC-028` starts).*

- **Persisted exit proof**: Closing a session returns separate fields for the
  leader process exit status and whether the driver's process group (`PGID`) is
  empty, and **persists `exit_proof` on the closed `SessionSnapshot`**
  (`GET /v2/sessions/{id}`) until the session is purged (not only transiently
  in the `DELETE /v2/sessions/{id}` response). Escaped descendants (such as
  `setsid` grandchildren, `DF-V2-001`) and sessions recovered after a daemon
  restart report `unknown`.
- **Session purge**: Permanently deletes a `closed` or `failed` session's
  database records, durable events, mailbox messages, and unshared artifacts
  while preserving artifacts referenced by any other session, returning an
  **explicit purge confirmation payload** (session ID and purge confirmation
  details). Purging a non-closed/non-failed session or a parent with unpurged
  children is rejected (`409 SNAPSHOT_CONFLICT`); purging a session that was
  already purged (or does not exist) returns `404 NOT_FOUND`.
- **Orphan-session discovery (`EPIC-036` `TASK-138`, Section 15)**: Callers that need to
  discover orphaned sessions after a crash or lost `POST /v2/sessions` response
  pass a caller-owned typed correlation reference in `context_refs` at session
  creation (for example, `aq:haeryong:attempt:<attempt-id>`) and query
  `GET /v2/sessions?context_ref=<ref>` (optionally combined with `workspace`).
  `EPIC-036` (`TASK-138`) completes before `EPIC-028` starts, so `context_refs`
  and indexed `context_ref` filtering are in place for unattended API consumers
  without a separate free-form label beside `context_refs`.

### 14.3 Inline Instructions

*Implementing Task: `TASK-130` (core, API, MCP, CLI).*

- Session creation may supply `inline_instructions: { name, text }` (`name` matching `[a-zA-Z0-9_-]+`, non-empty trimmed `text <= 64 KiB` UTF-8 bytes) in place of looking up a `.dolgorae/roles/<name>.md` file. Because no role frontmatter is consulted, an explicit `driver` is required.
- The session snapshot exposes `instruction_name` and `instruction_sha256` (raw UTF-8 SHA-256 of `inline_instructions.text` for inline sessions; `instruction_name = role` and the role file's snapshot digest for role-file sessions). `instruction_name` participates in the same ancestor `(role_or_instruction_name, workspace)` delegation cycle namespace as `role`.
- Supplying both `role` and `inline_instructions` in the same request is rejected (`400 BAD_REQUEST`). Role files continue working unchanged.

### 14.4 Reinforced Mailbox for Notes

*Implementing Task: `TASK-131` (core, API, MCP, CLI), using the `allow` rule
from `TASK-126`.*

Extends Section 3.2 additively for unattended sessions:

- **Message `kind` and sender attribution**: Every mailbox message carries a
  `kind` (`message`, `note`, `instruction`, `result`, `alert`; default
  `message`) and `sender_kind` (`host`, `self`, `actor`) separating host-posted
  messages from the session's own and peer-actor messages. External Host callers
  cannot spoof `from_session_id == session_id` (`400 BAD_REQUEST`).
- **First-turn delivery guarantee**: Messages pending (`delivered_in_turn_id IS
  NULL`) when the session's first turn is submitted are claimed atomically,
  prepended to that turn's driver input in cursor order framed by `kind` and
  `sender_kind` (reading spilled `> 256 KiB` blobs transparently), and recorded
  in `TurnRecord.delivered_mailbox_message_ids` and
  `MailboxMessage.delivered_in_turn_id`. Pre-dispatch body-resolution errors and
  synchronous non-timeout `send_turn` failures roll back the claim atomically
  only while the placeholder turn row is still `'reserved'`; any concurrent
  close/fail, daemon shutdown/detach recovery, resume, submission timeout, or
  post-`send_turn` finalization error moves the row out of `'reserved'` and
  preserves `delivered_in_turn_id` (`at-most-once` reservation-window claim
  preservation so dispatched first-turn inputs never redeliver on resume; see
  `DF-V2-009` regarding future cancellation separation between pre-dispatch and
  post-dispatch interruptions). Subsequent turns (`prior_turns > 0`) leave later
  mailbox messages unfolded (`delivered_mailbox_message_ids == []`).
- **Opt-in mailbox tool profile**: A non-delegating root session defaults to
  `mailbox_tools: "none"` (no internal MCP injected,
  `effective_settings.mailbox_output_available = { value: false, evidence:
  "dolgorae_enforced" }` and `SessionSnapshot.mailbox_tools = "none"`) or may
  opt into `mailbox_tools: "self_only"`
  (requiring driver MCP injection support and a configured MCP launcher binary or
  failing with `501 DRIVER_UNSUPPORTED`, injecting `"dolgorae"` with
  `--scoped --mailbox-profile self-only`, exposing only `actor_mailbox_send`
  and `actor_mailbox_read` with automatic inline pagination within `256 KiB`
  returning `"tok:<cursor>"` `next_page_token`s accepted directly by `after`;
  single entries whose serialized JSON exceeds `256 KiB` truncate subjects to
  256 bytes and set `inline_body_omitted: true` while preserving `message_id`,
  `cursor`, and `next_page_token`; enforcing `403 FORBIDDEN_SCOPE`
  defense-in-depth across non-mailbox routes and cross-session mailbox targets;
  and reporting `SessionSnapshot.mailbox_tools = "self_only"` and
  `mailbox_output_available = { value: true, evidence: "dolgorae_enforced" }`).
  Requesting `mailbox_tools: "full"` on a non-delegating root is rejected (`400
  BAD_REQUEST`). Delegated child sessions and root sessions with
  `allow_delegation: true` retain `full` scoped tools across creation and resume
  (reporting `SessionSnapshot.mailbox_tools = "full"`); attempting to disable
  or downgrade their `mailbox_tools` on creation or passing unknown fields
  (including `mailbox_tools`) on `resume` is rejected (`400 BAD_REQUEST`). When
  pre-v7 sessions lack a recorded `mailbox_output_available` snapshot entry,
  `none` defaults to `dolgorae_enforced (false)` and delegating sessions report
  `unverified` until resumed.
- **No artifact read access under `self_only`**: `self_only` actors cannot read
  `> 256 KiB` spilled mailbox bodies (whether posted by the External Host or by
  the session itself) through `actor_mailbox_read` because
  `actor_artifact_read` is not exposed and `/v2/artifacts` fails with `403
  FORBIDDEN_SCOPE`; `actor_mailbox_read` returns their `ArtifactRef` metadata
  with `inline_body: null` (without `inline_body_omitted`, which is added only
  when an oversized JSON-escaped inline entry is stripped from inline pages;
  pre-turn spilled notes still expand in full into Turn 1 framing).
- **Limits and approval bypass**: Per-message body size (default `1 MiB`) and
  per-bucket message count ceilings (`256` default for pending External Host
  messages with `delivered_in_turn_id IS NULL`, tracked independently from `256`
  default per non-host `from_session_id` sender across `"self"` and peer/child
  `"actor"` callers so neither the session itself nor one chatty child can
  starve the host or sibling actors; Turn 1 clears pre-turn Host quota while
  post-Turn-1 External Host messages remain unframed and bounded at `256` per
  session without an ack/prune protocol yet) fail closed with HTTP `413
  PAYLOAD_TOO_LARGE` and structured `details` (`limit_kind`:
  `"mailbox_message_bytes"` or `"mailbox_message_count"`, `limit`, `actual`),
  propagated verbatim as MCP tool errors (`isError: true`). Core performs a fast
  count pre-check before spilling bodies or reading referenced artifact
  metadata, followed by an authoritative count re-check and atomic
  `artifact_scopes` grant inside the mailbox insert transaction (if a concurrent
  race hits the limit after spill, the spilled blob remains session-owned and
  is reclaimed on purge without granting cross-tree scope). Because the internal
  server uses the reserved `"dolgorae"` name, the `allow` rule (`TASK-126`) lets
  mailbox tools run under any approval policy, including `auto_deny`.

## 15. Aquarium Correlation Context (I5)

This section specifies Dolgorae's externally observable correlation-context
behavior settled in `ADR-003` and aligned with the Gul repository
(`irootkernel/gul`), `docs/aquarium-interfaces/README.md`, "Aquarium interface
set v1" (revision `1.0.0`), commit `a53dd0f35e14e687559f7a7f0cc8e32e719ea712`
(I2 §4, I5 §7, §12 Open Item 17, and Appendix A decisions D10 through D14, D25,
D31, and D35).

*Implementing and protocol-synchronization Tasks:*

- *`TASK-138`*: `context_refs` grammar and bounds validation, `Aquarium-Context`
  header merge, SQLite `session_context_refs` storage and `SCHEMA_VERSION = 2`
  migration, delegated child inheritance, `SessionSnapshot.context_refs`,
  `GET /v2/capabilities` discovery field, `GET /v2/sessions` and CLI
  `workspace` / `context_ref` filters, `dolgorae session start` ambient
  `AQUARIUM_CONTEXT` merge, MCP `dolgorae_session_start` input and R3-17 output
  omission, plus synchronization of `docs/protocol/openapi-v2.yaml`,
  `docs/protocol/mcp-v2.md`, and `skills/use-dolgorae/SKILL.md`.
- *`TASK-139`*: SPI `env` map on `SessionSpec` and `ResumeSpec`, core
  `AQUARIUM_CONTEXT` composition and injected MCP `env` propagation, provider
  spawn environment hygiene (`probe`, `start_session`, `resume_session`) in
  `driver-codex-app`, `driver-claude-wire`, and `driver-agy-acp`, plus
  synchronization of `docs/protocol/drivers-v2.md`.
- *`TASK-140`*: Isolated black-box CLI E2E propagation test and authorized live
  CLI propagation observations recorded in `docs/protocol/drivers-v2.md`.
- *`TASK-165` (`EPIC-042`)*: Restores 1:1 `SessionSnapshot.context_refs` parity
  on External Host and Scoped Actor MCP tool results (`ADR-006` Decision 4,
  amending `ADR-003` D11 and R3-17 while preserving D11 on Dolgorae-authored
  inputs/requests and D13) and synchronizes `docs/protocol/mcp-v2.md` and
  `skills/use-dolgorae/SKILL.md`.

### 15.1 Reference Kinds, Grammar, and Fixed Bounds

- **Dolgorae reference kinds**:
  - `aq:dolgorae:session:<session_id>` (native ID form `sess-<uuidv7>`)
  - `aq:dolgorae:root-session:<session_id>` (native ID form `sess-<uuidv7>`)
- `root-session` names a session and indicates membership in that session's
  delegation tree. A root session carries both references with the same
  `session_id`. Exported context omits any parent reference because
  `SessionSnapshot` already returns `parent_session_id`, `root_session_id`, and
  `depth`.
- **Grammar**: Every reference matches
  `^aq:[a-z][a-z0-9]{0,31}:[a-z][a-z0-9-]{0,31}:[A-Za-z0-9][A-Za-z0-9._-]{0,186}$`
  and is at most `256` UTF-8 bytes.
- **Fixed bounds**:
  - At most `16` references stored per session record (`context_refs`).
  - At most `256` UTF-8 bytes per individual reference.
  - At most `4,096` UTF-8 bytes for a serialized `AQUARIUM_CONTEXT` JSON value
    or an `Aquarium-Context` HTTP header value.
- **Attribution-only semantics**: References grant no permission or scope.
  Dolgorae validates grammar and bounds only, never resolves foreign references,
  never computes Git references (D12; `aq:git:*` references from callers are
  accepted like any other reference), and never includes references in digests,
  idempotency keys, prompts, or model API requests (D11). References do not
  identify a daemon instance; a reference to a session on another Dolgorae
  instance stays unresolved (D14).

### 15.2 Session Creation, Header Merge, Child Inheritance, and Snapshots (`TASK-138`)

- **Creation inputs**: Callers supply explicit references via:
  - `POST /v2/sessions` JSON body field `context_refs: string[]`,
  - `POST /v2/sessions` HTTP header `Aquarium-Context` (R1-28, R3-18),
  - External Host MCP `dolgorae_session_start` parameter `context_refs`, and
  - CLI `dolgorae session start --context-ref <ref>` (repeatable).
- **Explicit validation**: Any malformed explicit reference or more than `16`
  explicit references fails closed with `400 BAD_REQUEST` (or CLI usage error
  before calling the daemon).
- **`Aquarium-Context` HTTP header rule (R1-28, R3-18)**: On `POST /v2/sessions`,
  the header may appear at most once, must contain visible ASCII (`0x21..=0x7E`,
  plus an optional single space `0x20` after each comma) within `4,096` raw
  UTF-8 bytes, and holds up to `16` valid references separated by commas (empty
  tokens or invalid references fail with `400 BAD_REQUEST`). When both JSON body
  `context_refs` and the `Aquarium-Context` header appear on the same request,
  the combined raw explicit reference count (body count plus header count) is
  checked against `16` before deduplication (failing with `400 BAD_REQUEST` if
  greater than `16`); body references then come first in given order, header
  references follow in given order, and duplicates keep the first occurrence. On
  non-creation routes, a valid `Aquarium-Context` header is advisory audit
  metadata and never alters stored `context_refs`.
- **Delegated child inheritance**: A child session created under an existing
  `parent_session_id` (via `POST /v2/sessions`, External Host
  `dolgorae_session_start` with `parent_session_id`, or Scoped Actor
  `actor_delegate`) inherits its parent's stored non-Dolgorae `context_refs`
  from SQLite, appended after any explicit child `context_refs`, deduplicated
  keeping first occurrence and capped at `16` stored slots (inherited entries
  beyond slot `16` are dropped without failing creation). Server-side
  inheritance reads only the parent session's stored record and never reads
  ambient process environment variables, preserving D13. Parent `aq:dolgorae:*`
  entries are excluded from inheritance because parent-child lineage is carried
  by `parent_session_id` and `root_session_id`.
- **Immutability and snapshots**: Stored `context_refs` never change after
  creation and survive `resume` and daemon restart. HTTP `SessionSnapshot`
  responses and CLI `dolgorae session` outputs always include `context_refs`
  (returning `[]` when none were supplied or for sessions created before
  `SCHEMA_VERSION = 2`). All existing response fields remain unchanged.
- **MCP `SessionSnapshot` parity (`ADR-006` Decision 4, amending `ADR-003`
  D11 / R3-17; *Implementing Task: `TASK-165` / `EPIC-042`*)**: From `TASK-165`,
  External Host and Scoped Actor MCP session and wait tools return the full
  `SessionSnapshot` (including `context_refs`) identically to HTTP
  `/v2/sessions*` and CLI `dolgorae session *` (prior to `TASK-165`, MCP tool
  results omitted `context_refs` under `R3-17`). `ADR-003` D11 remains enforced
  on Dolgorae-authored inputs and direct provider requests (prompts, role
  instructions, digests, idempotency keys, and Dolgorae-initiated outbound
  provider API requests never carry correlation references), while Scoped Actor
  MCP tool results returned to a provider CLI now include `context_refs` in
  `content[].text` and may be forwarded by that provider CLI to its model API;
  `ADR-003` D13 remains strictly enforced (`dolgorae mcp` never reads
  `AQUARIUM_CONTEXT` from its own process environment).
- **Capability discovery**: `GET /v2/capabilities` includes an additive
  `context_refs` object (`supported: true`, `max_refs: 16`,
  `max_ref_bytes: 256`, `max_env_bytes: 4096`, `max_exported_external_refs: 14`,
  `env_var: "AQUARIUM_CONTEXT"`, `header: "Aquarium-Context"`) so callers can
  detect support before sending `context_refs`.

### 15.3 Ambient Reading and Merge Rule (`TASK-138`)

- Only the short-lived `dolgorae session start` command reads
  `AQUARIUM_CONTEXT` from its process environment. `dolgorae serve` and
  `dolgorae mcp` never read `AQUARIUM_CONTEXT` from their launch or process
  environment (D13); a root session started via MCP carries references only when
  supplied explicitly in `context_refs`, whereas a delegated child created via
  `parent_session_id` or `actor_delegate` may additionally inherit stored
  non-Dolgorae references from its parent record in SQLite.
- Merge order is explicit `--context-ref` values first (in given order), then
  ambient `AQUARIUM_CONTEXT` references (in given order), deduplicated keeping
  the first occurrence up to `16` stored references (D10).
- **Byte bound and invalid ambient handling (D25, R1-26)**:
  - Incoming ambient `AQUARIUM_CONTEXT` enforces the `4,096`-byte cap on the raw
    received UTF-8 byte length before JSON parsing (and `Aquarium-Context` HTTP
    headers enforce `4,096` raw UTF-8 bytes before splitting). Exported
    `AQUARIUM_CONTEXT` enforces the `4,096`-byte cap on the generated compact
    JSON UTF-8 byte length `{"v":1,"refs":[...]}` with no extra whitespace.
  - If ambient `AQUARIUM_CONTEXT` is non-UTF-8, exceeds `4,096` UTF-8 bytes,
    cannot be parsed as JSON, is not a JSON object, has `v` missing or not the
    exact integer `1`, or has `refs` missing or not a JSON array, the ambient
    variable is ignored as a whole and the CLI emits one diagnostic on stderr.
    Unknown top-level keys alongside `v` and `refs` are ignored.
  - When `refs` is a JSON array, each element that is not a JSON string, fails
    grammar or the `256`-byte limit, or exceeds slot `16` after merging with
    explicit references is dropped individually while valid entries are kept.
  - In every degraded ambient case, `dolgorae session start` proceeds and emits
    exactly one diagnostic on stderr while keeping `--json` stdout valid JSON.

### 15.4 Exported Provider Context and Environment Hygiene (`TASK-139`, `TASK-140`)

- **Composition**: On every session start and resume, `dolgorae-core` builds
  `AQUARIUM_CONTEXT` as compact JSON `{"v":1,"refs":[...]}` containing:
  1. `aq:dolgorae:session:<session_id>`,
  2. `aq:dolgorae:root-session:<root_session_id>`, and
  3. a contiguous prefix of the session's stored non-Dolgorae references, in
     stored order, capped at `14` external references and at `4,096` UTF-8
     bytes for the generated compact JSON value (D10, R1-26). With two fixed
     Dolgorae references and `14` maximum-length (`256`-byte) external
     references, the real compact export maximum is `3,775` UTF-8 bytes
     (`<= 4,096`); `TASK-139` verifies both that real `2 + 14` maximum and
     synthetic `4,095`/`4,096`/`4,097`-byte cap boundary vectors against the
     export byte-cap logic.
- Stored `aq:dolgorae:*` references (such as a launching session recorded at
  creation) remain on the session record and are never exported, so downstream
  readers always observe one session and one root session.
- Any stored non-Dolgorae reference omitted by the `14`-slot cap or the
  `4,096`-byte cap stays on the record and produces one structured warning
  diagnostic in `dolgorae serve`'s log per start or resume.
- **Set-or-remove on every provider spawn (D13, R3-19)**: Every provider
  subprocess spawn in `driver-codex-app`, `driver-claude-wire`,
  `driver-agy-acp`, `driver-grok-acp`, and `driver-zcode-app` (session start, session resume, and
  session-less version probes) removes any inherited `AQUARIUM_CONTEXT` and `DOLGORAE_ACTOR_TOKEN`,
  never adds any `DOLGORAE_*` variable to the provider process environment, and
  sets `AQUARIUM_CONTEXT` only when the session or resume specification
  provides it.
- **Injected MCP entries**: Every `McpServerInjection` created by Dolgorae
  carries the same composed `AQUARIUM_CONTEXT` in its `env` map so injected
  MCP servers receive the context regardless of provider environment
  inheritance.
- **Local process vs. model API boundary (D11, R1-15, amended by `ADR-006`
  Decision 4)**: The local provider CLI process receives `AQUARIUM_CONTEXT` in
  its OS environment, whereas Dolgorae-authored prompts, role instructions, and
  Dolgorae-initiated requests to the provider's model API never carry
  correlation references (from `TASK-165`, Scoped Actor MCP tool results return
  full `SessionSnapshot.context_refs` per Section 15.2 and may be forwarded by
  the provider CLI to its model API).
- **Live propagation verification (`TASK-140`)**: Observed per-provider
  forwarding of `AQUARIUM_CONTEXT` to provider-run commands and provider-started
  MCP servers is recorded by CLI version in `docs/protocol/drivers-v2.md`.

### 15.5 Session List Filters (`TASK-138`)

`GET /v2/sessions` and `dolgorae session list` support two additive filters,
combinable with `parent_session_id`, `root_session_id`, and `status`:

- `workspace` (`--workspace`): Exact match against the session's stored
  canonical workspace path, backed by `idx_sessions_workspace`. Empty values
  fail with `400 BAD_REQUEST`. If the queried path exists, Dolgorae
  canonicalizes it via `fs::canonicalize`; if the path no longer exists on
  disk, Dolgorae canonicalizes the longest existing ancestor directory and
  appends the lexically normalized remaining segments without a trailing slash,
  returning matching historical sessions or an empty list without error.
- `context_ref` (`--context-ref`): Exact match against `session_context_refs`,
  backed by `idx_session_context_refs_ref`. Malformed `context_ref` query
  values fail with `400 BAD_REQUEST`.
