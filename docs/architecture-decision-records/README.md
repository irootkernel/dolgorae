# Architecture Decision Records

This directory records accepted architectural decisions, their rationale, and
rejected alternatives for Dolgorae v2.

## ADR-001: Dolgorae v2 Clean-Break Multi-Provider Actor Architecture

- **Status**: Accepted (Decisions 1, 3, and 5 amended by `ADR-002`; Decisions 1 and 3 amended by `ADR-004` and `ADR-005`; Rejected Alternative 3 superseded by `ADR-005`)
- **Date**: 2026-11-26
- **Scope**: Entire Dolgorae v2 repository (`feat/v2-actor-core`; v0.1.4 preserved on `legacy/v0.1.4` at `b083146`)

### Context

Dolgorae v0.1.4 grew to ~316,000 lines of Rust tightly coupled to a single
provider (`codex app-server`), gRPC/Protobuf (`tonic`/`prost`/`buf`), Go
consumer bindings, and multi-generation ledger/profile compatibility layers.
Supporting multiple Tier-1 structured agent CLIs (`codex`, `claude`, `agy`)
plus unified hierarchical actor delegation inside that monolith would multiply
complexity and lock every consumer to Codex-specific assumptions.

### Decision

1. **Clean-Break Reset**: Archive v0.1.4 unmodified on `legacy/v0.1.4` (`b083146`) and rebuild Dolgorae v2 from scratch as an 8-crate Rust 2024 workspace with strict mechanical dependency guards and production line budgets (`<= 15,000` lines core/api/mcp/cli/spi, `<= 1,500` lines per driver).
2. **UDS HTTP/1.1 JSON + SSE**: Replace gRPC/Protobuf/Buf with a local Unix domain socket HTTP/1.1 JSON + SSE API (`axum`/`hyper`) authenticated via OS peer credentials (`LOCAL_PEERCRED` via safe `tokio::net::UnixStream::peer_cred()`).
3. **Pure Tier-1 Structured Drivers**: Implement only structured wire-protocol drivers behind `dolgorae-spi`:
   - `driver-codex-app` (`codex app-server --stdio`)
   - `driver-claude-wire` (`claude -p --verbose --input-format stream-json --output-format stream-json ...`)
   - `driver-agy-acp` (`agy acp --stdio`; amended by `ADR-002` to base invocation `agy acp --stdio --process-per-session`)
4. **Unified Session / Actor / Delegation / Mailbox (Model 1-A) + Scoped MCP**: Unify root sessions and delegated child actors under one Session model, injecting `dolgorae mcp --scoped` with a per-actor bearer token (`DOLGORAE_ACTOR_TOKEN`) into child agents.
5. **Independent Local Daemon (`dolgorae serve`)**: Run Dolgorae as a standalone same-user local daemon rather than embedding it inside a UI wrapper or per-consumer helper process.
6. **Tolerant Reader SPI**: All SPI structs ignore unknown fields, and SPI enums (`InteractionKind`, `DecisionKind`, `ToolActivityStatus`, `TurnTerminalStatus`, `NormalizedEvent`) deserialize unknown variants into explicit `Unknown` / `Unsupported` fallbacks so upstream CLI updates cannot break deserialization.
7. **Consumer Compatibility Boundary**: Gul H4 and other frozen v0.1.4 gRPC consumers remain on `legacy/v0.1.4` until their dedicated Stage 2 migration task (Stage 2 Gul migration completed in `EPIC-026` / `TASK-104`).

### Rejected Alternatives

- **Incremental migration of v0.1.4 monolith**: Rejected. Retaining 316k LOC of Codex-specific profile/carrier/ledger/gRPC state machines would violate the 15k LOC maintainability budget and leak v0.1 vocabulary across providers.
- **Hybrid `herdr-core` / PTY scraping fallback**: Rejected. PTY screen parsing is brittle for structured approvals, tool calls, and deterministic `output_schema` extraction; Tier-1 structured stdio protocols exist for Codex, Claude, and Agy.
- **Embedding `zcode` or proprietary harness runtimes**: Rejected. Dolgorae must remain provider-neutral and depend only on documented local CLI protocols. (`ADR-005` narrows this: embedding stays rejected, while launching the user's installed ZCode `app-server` is allowed.)
- **Gul wrapper daemon**: Rejected. Making Gul own Dolgorae's daemon lifecycle would couple CLI, Aquarium, and MCP users to a desktop host and leak Gul concepts (`Carrier`, `ControllerKind`, `Profile`) into the core control layer.
- **Retaining gRPC / Buf / Go toolchain**: Rejected. Local UDS HTTP/1.1 JSON + SSE removes Buf/protoc/Go build dependencies, simplifies debugging and SSE replay (`Last-Event-ID`), and keeps the toolchain to Rust 1.97.1 + Python 3 stdlib.

### Consequences

- Build and validation require only Rust 1.97.1 (`rustfmt`, `clippy`) and Python 3 stdlib (`make test`).
- Driver isolation and line budgets are enforced mechanically in CI and local gates.
- Stage 1 delivers the complete v2 daemon, core engine, 3 Tier-1 drivers, and dual-mode MCP (`EPIC-025`, completed); Stage 2 migrates Gul (`EPIC-026`, completed); Stage 3 integrates Haeryong and Aquarium (`EPIC-032`).

## ADR-002: Driver Runtime Crate, Unified Driver Contract, Session Constraints, and Activity Status

- **Status**: Accepted (Amendments 1 and 4 and Decision 6 amended by `ADR-004` and `ADR-005`; Decisions 5 and 6 amended by `ADR-006`)
- **Date**: 2026-11-30
- **Scope**: Workspace layout and mechanical guards, all three Tier-1 drivers (`driver-codex-app`, `driver-claude-wire`, `driver-agy-acp`), `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, `dolgorae-cli`, and consumer daemon topology
- **Amends**: `ADR-001` Decisions 1, 3, and 5

### Context

`EPIC-025` delivered the three Tier-1 structured drivers and `EPIC-026`
completed the Stage 2 Gul migration, leaving the five core crates at 11,633 of
their 15,000-line budget and each driver between 1,424 and 1,467 of its
1,500-line budget. Live characterization in `TASK-105`
(`docs/protocol/drivers-v2.md`) exposed concrete protocol differences across
`codex-cli 0.172.0`, `claude 2.1.332`, and `agy 1.5.20`:

- Authentication reporting timing differs: Codex answers `account/read` before
  `thread/start`, Claude exposes `claude auth status --json` pre-session while
  emitting `system/init` only on the first turn (and `ANTHROPIC_API_KEY`
  overrides an OAuth login immediately), and Agy returns
  `_meta.antigravity.tier` in `session/new`.
- Tool removal and containment differ: Claude supports exact `--tools` lists
  and `--restricted`; Codex removes shell, sub-agents, and web search through
  per-thread config while leaving `functions.exec` in a V8 isolate and has no
  native read-only root attachment parameter; Agy cannot remove built-in tools
  (including `search_web`) and relies on mode selection and permission prompts.
- Denied-request turn completion differs: Codex `decline` and Claude `deny`
  (`interrupt: false`) finish with an assistant explanation, Codex `cancel`
  interrupts immediately, and Agy `deny` ends `session/prompt` with
  `stopReason: "end_turn"` and no `agent_message_chunk`.
- Non-persistent provider history is native on Codex (`ephemeral: true`, where
  sub-agent startup fails) and Claude (`--no-session-persistence`), and absent
  on Agy.

At the same time, unattended consumers (starting with Haeryong's wiki-manager
sessions across all three providers) require enforceable per-session
constraints, explicit evidence reporting, caller-supplied MCP allow rules,
structured activity status, and optional dedicated daemon instances.

### Amendments to ADR-001

1. **Amends `ADR-001` Decision 1 (Workspace Crates and Line Budgets)**:
   Dolgorae v2 expands from an 8-crate to a 9-crate Rust 2024 workspace by
   adding `dolgorae-driver-runtime` at `crates/drivers/dolgorae-driver-runtime/`
   (implemented in `TASK-108`). Physical production line budgets enforced by
   `tools/check_v2_guards.py` change to:
   - Core group (`dolgorae-spi` + `dolgorae-core` + `dolgorae-api` +
     `dolgorae-mcp` + `dolgorae-cli`): `<= 22,000` lines (raised from `15,000`,
     where baseline stands at `11,633`, to accommodate `EPIC-028` through
     `EPIC-037`, including `EPIC-034` and `EPIC-035` unattended-session
     contracts and `EPIC-036` correlation context).
   - Shared driver runtime (`dolgorae-driver-runtime`): `<= 1,500` lines.
   - Each provider driver (`driver-codex-app`, `driver-claude-wire`,
     `driver-agy-acp`): stays `<= 1,500` lines.
2. **Amends `ADR-001` Decision 3 (`driver-agy-acp` Launch Invocation)**:
   `driver-agy-acp` uses `agy acp --stdio --process-per-session` as its base
   invocation (preserving existing arguments for sessions that request no
   constraints, per `TASK-133`), superseding the bare `agy acp --stdio` form
   recorded before `agy` live verification. Optional flags verified in
   `docs/protocol/drivers-v2.md` (`--gemini-dir`,
   `--include-default-customizations=false`, `--add-dir`, `--sandbox`) are
   appended only for sessions that request the corresponding isolation,
   `read_roots`, `write_scope`, or `network_access` options.
3. **Amends `ADR-001` Decision 5 (Dedicated Daemon Home and Socket)**:
   Dolgorae remains a standalone same-user local daemon (`dolgorae serve`) with
   a fixed default per-user home (`~/.dolgorae`) when omitted, and a consumer
   such as Haeryong may run a separate daemon instance by passing explicit
   `--home` (`DOLGORAE_HOME`) and `--socket` (`DOLGORAE_SOCKET`) paths (already
   accepted by `dolgorae-cli`). No consumer embeds Dolgorae in-process;
   isolation is achieved via a dedicated daemon instance. `TASK-107` aligns
   `docs/specs/README.md` §4, `docs/architecture/README.md` §4, and `AGENTS.md`
   to this rule.
4. **Amendment 4: Amends `ADR-002` Amendment 1 (Driver Runtime and Provider
   Driver Line Budgets)**:
   Master approved raising the shared driver runtime and per-driver physical
   production line budgets enforced by `tools/check_v2_guards.py` so `EPIC-034`
   constraint enforcement, configuration isolation, caller-supplied MCP allow
   rules, read roots, and extended tool activity remain readable inside their
   owning layers without pushing driver mechanics or wire parsing into
   `dolgorae-spi`:
   - Core group (`dolgorae-spi` + `dolgorae-core` + `dolgorae-api` +
     `dolgorae-mcp` + `dolgorae-cli`): remains `<= 22,000` lines.
   - Shared driver runtime (`dolgorae-driver-runtime`): raised from `1,500` to
     `<= 2,000` lines.
   - Each provider driver (`driver-codex-app`, `driver-claude-wire`,
     `driver-agy-acp`): raised from `1,500` to `<= 2,200` lines.
   All other `ADR-002` mechanical invariants remain unchanged: the 9-crate
   workspace membership, transitive crate isolation, `BANNED_TERM_PATTERNS`,
   `test-support` feature containment, and the trailing `#[cfg(test)] mod`
   anti-evasion rule.

### Decision

#### 1. Three-Class Rule for Provider Differences

Every behavioral difference across providers falls into exactly one of three
classes:

1. **Absorbed inside the driver**: framing quirks (Codex omitting `"jsonrpc"`,
   Agy dual-case keys and `[{"name","value"}]` MCP env arrays), turn interrupt
   wire translation (Claude `result` `subtype: "error_during_execution"` mapped
   to `TurnCompleted` `interrupted` specifically when answering an explicit
   host `interrupt` control request, never for unrelated execution errors), and
   closing open turns on unexpected EOF.
2. **Surfaced as a structured capability**: real behavioral differences that
   core or a caller branches on (replacing flat boolean flags with structured
   capabilities and a per-driver feature list, including native structured
   output, model/effort scoping, non-persistent history support, read-only root
   attachment support, web-tool search-only vs arbitrary fetch, and native
   workspace file deletion).
3. **Kept visibly distinct**: enforcement guarantees where unifying wording
   would overstate what a provider enforces. For example, `read_only`
   enforcement differs across providers: Codex uses an OS-enforced `readOnly`
   sandbox; Claude uses `--disallowedTools` plus `can_use_tool` hard-denial
   (noting `--restricted` alone confines file tools to the workspace and
   `--add-dir` directories while still permitting workspace writes unless edit
   tools are removed or denied); and Agy uses `default` mode with
   `session/request_permission` denial, which applies only to requests that
   actually reach ACP (without `--gemini-dir` isolation, user permission
   settings may pre-allow edits before ACP prompts, and `TASK-114` verified
   live on `agy 1.5.25` that `--sandbox` still permits `/tmp` and `$TMPDIR`
   shell writes and user-setting-dependent network egress). Where
   a bypass path remains possible on a provider, a `required: true` constraint
   fails creation and a `required: false` constraint proceeds with
   `"evidence": "unverified"`. Similarly, Agy cannot remove `search_web`, and
   `invoke_subagent` on Agy starts without a permission prompt (though
   `TASK-114` confirmed child `write_file`, `run_command`, and outside
   `read_file` calls propagate to parent ACP `session/request_permission`;
   subagent network egress remains `unobserved`).

#### 2. Ninth Crate (`dolgorae-driver-runtime`), Guard Rules, and Uniform Driver Layout

- **Shared runtime crate**: `dolgorae-driver-runtime`
  (`crates/drivers/dolgorae-driver-runtime/`) owns provider-neutral driver
  mechanics: NDJSON line framing, JSON-RPC/control request correlation,
  process-group (`PGID`) supervision and teardown, binary probing and SHA-256
  identity hashing, and child process environment hygiene (API-key scrubbing
  and `AQUARIUM_CONTEXT` injection/removal). Provider wire protocols, policy
  decisions, and event translation stay inside each `driver-*` crate.
- **Guard rules (`tools/check_v2_guards.py`, updated in `TASK-108`)**:
  - `dolgorae-driver-runtime` intentionally omits the `driver-` prefix so
    `driver-*` remains reserved for provider adapters, and `tools/check_v2_guards.py`
    tracks it as a dedicated shared-runtime crate alongside `CORE_GROUP_CRATES`
    and `EXPECTED_DRIVER_CRATES`.
  - `dolgorae-driver-runtime` may depend within the workspace only on
    `dolgorae-spi` (never on any `driver-*`, `dolgorae-core`, `dolgorae-api`,
    `dolgorae-mcp`, or `dolgorae-cli`), is subject to
    `SPI_FORBIDDEN_EXTERNAL_DEPS`, and is scanned by `BANNED_TERM_PATTERNS` so
    it stays provider-neutral.
  - Each `driver-*` crate may depend within the workspace only on
    `dolgorae-spi` and `dolgorae-driver-runtime`, and never on sibling drivers.
  - `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, and `dolgorae-mcp` remain
    transitively isolated from both `driver-*` and `dolgorae-driver-runtime`
    across `normal`, `dev`, and `build` dependencies. `dolgorae-cli` remains
    the sole composition root.
- **Uniform internal layout**: All three `driver-*` crates adopt the five-module
  layout `lib`, `launch`, `protocol`, `translate`, and `session` (implemented
  in `EPIC-028`, `EPIC-029`, and `EPIC-030`). Keeping identical module
  boundaries across drivers separates CLI spawn and environment setup, wire
  schemas, event normalization, and session lifecycle consistently, which makes
  cross-driver audits predictable and keeps each adapter maintainable under its
  line budget (initially `1,500` lines; raised to `2,200` lines by Amendment 4).
- **Shared mock driver and conformance suite placement**: Because
  `tools/check_v2_guards.py` checks transitive workspace dependency isolation
  across `dev-dependencies` as well as `normal` dependencies:
  - The shared mock driver lives in `dolgorae-spi` behind a `test-support`
    feature so `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, `dolgorae-cli`,
    and driver tests can all use it without crossing driver boundaries.
  - The shared driver conformance suite (`TASK-111`) lives in
    `dolgorae-driver-runtime` behind a `test-support` feature so all three
    `driver-*` integration suites reuse one contract test harness.
  - Line-budget accounting (`TASK-108`): `tools/check_v2_guards.py` excludes
    dedicated `test-support` modules gated by `#[cfg(feature = "test-support")]`
    from physical production line budgets (`22,000` Core group and `2,000`
    `dolgorae-driver-runtime` per Amendment 4, raised from `1,500`), and
    enforces that no non-dev workspace
    dependency enables `test-support` so production binaries never include test
    harnesses.
- **Core persistence repositories**: The repository pattern applies only to
  `dolgorae-core` SQLite persistence, organized as plain per-aggregate modules
  without repository traits (`EPIC-034` / `TASK-118`).

#### 3. Public Contract Evolution and Deprecation Procedure

- Public API, MCP, and SPI schema changes are additive first.
- A superseded field stays populated alongside its replacement and is marked
  deprecated with three attributes in the protocol docs: `deprecated_since`
  (Dolgorae version), `replacement` (canonical field name), and
  `removal_condition` (a consumer milestone condition, never a calendar date).
- A deprecated field is removed only after its `removal_condition` is verified.
  In particular, superseded public fields targeted by `TASK-123` under
  `EPIC-033` may be removed only after confirming that a released Gul version
  reads the replacement fields.

#### 4. Activity Status Vocabulary and State Machine

- Dolgorae adopts the OSC 7501 activity vocabulary (`idle`, `working`, `done`,
  `blocked`, `error`, plus blocked kinds `auth`, `quota`, `rate_limit`,
  `permission`, `question`) as **Dolgorae's own contract vocabulary**. Core,
  API, and MCP source never name `herdr-core`, which `tools/check_v2_guards.py`
  continues to forbid there.
- Activity status is delivered through the HTTP JSON/SSE API and MCP, stays
  strictly separate from session lifecycle `status`, and adds no terminal or
  PTY path.
- **`done` persistence**: State transitions are deterministic with no timer
  expiry. A freshly created or resumed session starts `idle`; starting a turn
  enters `working`; normal turn completion enters `done` and stays `done` until
  a new turn starts (`working`), a session error occurs (`error`), or the
  session closes. Reading session status never clears `done`.
- **Parent status during child delegation**: A parent session reports only its
  own activity status (`working` while its own turn executes, or `done`/`idle`
  between its own turns). A delegated child's `working` or `blocked` state is
  never promoted onto the parent's `activity_status`; consumers observe child
  states directly via `GET /v2/sessions?root_session_id=<id>`.

#### 5. Session Constraints, Effective Settings, and Wire Shapes

- **Request constraint wire shape**: Each caller-requested constraint at
  session creation uses `{ "value": <T>, "required": <bool> }`.
  - When `required: true` and the provider or driver cannot enforce the
    constraint, session creation fails before any turn runs.
  - When `required: false` and the constraint cannot be enforced, creation
    proceeds and the effective setting is reported with `"evidence": "unverified"`.
  - Omitting a constraint applies the unconstrained default, except for
    subscription-only authentication and API-key environment scrubbing, which
    apply to every session.
- **Effective settings report wire shape**: Every reported effective setting
  uses `{ "value": <T | null>, "evidence": "provider_reported" | "dolgorae_enforced" | "unverified" }`.
  When a setting cannot be observed on the active provider, `value` is `null`
  and `evidence` is `"unverified"`, except `auth_mode`, which uses its explicit
  enum value `"unknown"` with `"evidence": "unverified"` whenever the provider
  cannot distinguish authentication modes.
- **Tool surface judged by effect**: Native tools outside the requested surface
  are either removed or contained so they cannot write outside the write scope,
  run commands, or use the network. The effective report states which form
  applies (`removed` vs `contained`), what enforces it, and which native tools
  remain. Refined against `TASK-105` (`docs/protocol/drivers-v2.md` row 13):
  - Claude restricts built-in tools to an exact set via `--tools`; `--restricted`
    removes shell/code-running tools and `WebFetch` by default unless `--tools`
    re-adds them, and leaves `WebSearch` and sub-agent tools unless `--tools`
    omits them. Constraint satisfaction is therefore evaluated against the
    effective final tool list, not `--restricted` in isolation.
  - Codex removes shell, web search, and sub-agent tools through per-thread
    config, while `functions.exec` remains declared in a V8 isolate (no direct
    filesystem, shell, or network access; its reach through additional attached
    host or MCP tools remains `unobserved`).
  - Agy exposes no tool-removal flag; `search_web`, in-workspace/`--add-dir`
    reads, and `invoke_subagent` start without `session/request_permission`,
    while file edits, shell commands, and child subagent `write_file` /
    `run_command` / outside-workspace `read_file` calls prompt on parent ACP
    (only for requests reaching ACP; without `--gemini-dir` isolation user
    permission settings may pre-allow edits, and `TASK-114` confirmed live on
    `agy 1.5.25` that `--sandbox` still permits `/tmp` and `$TMPDIR` shell
    writes and user-setting-dependent network egress).
  - Whenever a remaining native tool outside the requested surface, a possible
    prompt bypass (such as unisolated Agy user permission settings), or an
    unverified provider boundary (such as Agy's unprompted
    `read`/`search_web`/`invoke_subagent` or `/tmp`/`$TMPDIR`-permitting
    `--sandbox`, confirmed live on `agy 1.5.25` in `TASK-114`) prevents
    guaranteeing the requested effect on provider built-in tools, the
    constraint is treated as unenforced: session creation fails when
    `required: true`, and proceeds with `"evidence": "unverified"` when
    `required: false`. External side effects of caller-declared MCP servers are
    reported separately on `mcp_servers` rather than downgrading `tool_surface`.
    An unremovable provider web search tool (`agy` `search_web`) is evaluated
    separately under `web_search` below and does not by itself mark
    `tool_surface` or `network_access` as violated or `"unverified"` when
    `web_search: { value: false, required: false }` is requested.
- **Provider configuration isolation (two groups)**:
  Both groups are reported independently in effective settings with their own
  applied result and evidence level (`provider_reported`, `dolgorae_enforced`,
  or `unverified`). Requesting `config_isolation: { value: true, required: true }`
  enforces **Group 1 only**; Group 2 is best-effort removed where the provider
  allows and reported independently so accepted Group 2 partial isolation
  (such as Codex's `~/.codex/AGENTS.md` and skills) does not fail creation:
  - **Group 1 (must remove when isolation is requested)**: user hooks, plugin
    and connector tools, and user-level MCP servers.
  - **Group 2 (remove where provider allows, report where it does not)**:
    instruction text, memory text, and skill lists. Refined against `TASK-105`
    (`docs/protocol/drivers-v2.md` row 12) and aligned with `TASK-125`:
    - Codex: `TASK-125` applies per-thread `config` overrides in `thread/start`,
      which remove Group 1 (hooks, plugin/connector tools, user MCP servers)
      and memory while leaving `~/.codex/AGENTS.md` and skills in Group 2
      present and reported (including loaded `instructionSources`). `TASK-105`
      also observed that a separate `CODEX_HOME` containing only `auth.json`
      additionally removes `~/.codex/AGENTS.md` (`instructionSources: []`)
      while shared `~/.agents/skills/` still appears in `skills/list` (whether
      separate `CODEX_HOME` alone suppresses cloud connectors/plugins without
      per-thread overrides remains `unobserved`); that separate-home mechanism
      is documented as an observed baseline option, while `TASK-125` delivers
      per-thread isolation with explicit Group 1 and Group 2 reporting.
    - Claude uses `--setting-sources ""` with `--strict-mcp-config` and
      `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`. Live `TASK-117` / `EPIC-030`
      verification on `claude 2.1.337` and `2.1.339` confirmed that `--setting-sources ""` +
      `--strict-mcp-config` removes workspace hooks, workspace `apiKeyHelper`,
      user MCP servers, user/marketplace plugins, and hosted `claude.ai`
      connectors (`mcp__claude_ai_*`, leaving only `@builtin` plugins) while
      keeping OAuth subscription login (`config_isolation.group_1` =
      `dolgorae_enforced` with post-turn `system/init` leak downgrade), and that
      `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` removes the auto-memory prompt section
      alongside `CLAUDE.md`/`AGENTS.md`/skills suppression (Group 2 remains
      reported `unverified` because `claude 2.1.339` emits no protocol-level
      instruction/memory confirmation on `initialize` or `system/init`).
    - Agy uses `--gemini-dir` with `--include-default-customizations=false`
      (and `cmd.current_dir(&spec.workspace)`). Direct CLI probes and
      `TASK-114` live driver tests on `agy 1.5.25` confirmed that this excludes
      `~/.gemini/config/` (user rules, skills, plugins, ambient MCP servers,
      and user `hooks.json`) when Keychain supplies silent sign-in, while
      workspace-local `.agents/hooks.json` still fires,
      `--include-default-customizations=false` alone does not exclude
      `~/.gemini/config/`, and file-backed
      `~/.gemini/antigravity-cli/antigravity-oauth-token` sessions fail
      `-32000` (`Auth`) under `--gemini-dir <tmp>`. For optional isolation
      (`config_isolation: { value: true, required: false }`), `driver-agy-acp`
      tries `--gemini-dir` first and, only on `-32000` (`Auth`), cleans up the
      temp dir and retries once unisolated while reporting Group 1 and Group 2
      all-`false` and `unverified`; `required: true` remains strictly
      fail-closed without retrying. Isolation therefore stays `unverified` and
      saved user permission-grant / file-backed OAuth residuals are tracked in
      `docs/deferred-feedback/README.md` (`DF-V2-008`).
- **Web search option**: Web search is a separate per-session option that a
  restricted tool surface leaves off unless requested. A provider that cannot
  remove it (`agy` `search_web`) reports it as present (`web_search` effective
  setting and remaining native tools) and fails creation when
  `web_search: { value: false, required: true }`. When
  `web_search: { value: false, required: false }` is requested, that
  unremovable web search tool is reported via `web_search` and does not by
  itself mark `tool_surface` or `network_access` as violated or `"unverified"`.
- **Caller-supplied MCP `allow` rule and sandbox boundary**: An `allow` rule
  governs **approval bypass only**, letting tool calls to a declared MCP server
  run under any approval policy without surfacing an interaction. Restricting
  `allow` strictly to caller-declared servers and Dolgorae's own mailbox tools
  prevents distinct ambient user-configured MCP servers from bypassing approval
  policies while letting unattended callers invoke their declared tools and
  mailbox endpoints without interactive round trips (subject to the flat
  `mcp_<server>_<tool>` prefix and ambient collision residual documented for
  Agy in `docs/specs/README.md` §13.6 while `user_mcp_servers_removed` stays
  `"unverified"`). Claude enforces it provider-side
  via `--allowedTools`; Codex and Agy enforce it driver-side by answering
  matching approval requests without emitting a user interaction. `write_scope`,
  `network_access`, and `tool_surface` evaluate the provider's built-in tools
  and sandbox boundaries, so attaching a caller-declared MCP server does not
  downgrade those effective settings to `"evidence": "unverified"` or fail
  `required: true` — **except** on `zcode-app` `0.18.4` (`TASK-153` amendment),
  where non-empty `mcp_servers` switches tool filtering from `ToolList::Allow`
  to `ToolList::Deny`, so enforced (`required: true`) `tool_surface`,
  `network_access: false`, or `web_search: false` requires
  `config_isolation: { value: true, required: true }`, and enforced
  `write_scope` or `read_roots` requires both
  `config_isolation: { value: true, required: true }` and a constraint that
  removes `Bash` (`Agent` is removed automatically under `ToolList::Deny`).
  Because `TASK-105` verified across providers that caller-supplied MCP servers
  execute outside the provider sandbox, `mcp_servers` carries separate factual
  metadata noting that external MCP servers run outside the provider sandbox,
  and `allow` makes no claim of provider sandbox enforcement over external MCP
  server side effects. When a caller opts in via
  `require_mcp_attach_verification: false` (`TASK-153`) on a driver without
  synchronous attach verification (`agy-acp`, `grok-acp`, `zcode-app`),
  `effective_settings.mcp_servers` reports `evidence: "unverified"` with the
  unchanged `AttachedMcpServer` wire shape where `attached: true` means
  *"declared and forwarded at launch (attachment not synchronously verified)"*,
  `tool_count: 0` means *"unknown (not synchronously observable)"*, and
  `runs_outside_provider_sandbox: true`.

#### 6. Subscription-Only Auth, Child Environment Hygiene, and Qualified Versions

- **Subscription login only (deliberate change for all sessions)**: Dolgorae
  supports subscription logins only (`auth_mode = subscription`). Every driver
  removes provider API-key environment variables from the child process
  environment on **every** session (including sessions that request no
  constraints), because `TASK-105` verified that `ANTHROPIC_API_KEY` overrides
  an active Claude OAuth login immediately. Any session whose provider
  explicitly reports `usage_billed` before session creation returns fails at
  creation before a turn runs:
  `codex` checks `account/read` (where `account.type: "chatgpt"` confirms
  `subscription` and `account.type: "apiKey"` is schema-declared and
  `unobserved` live), `claude` checks `claude auth status --json` pre-session
  and also re-checks `apiKeySource` when `system/init` arrives after the first
  turn is submitted (if `usage_billed` is detected post-creation, the driver
  and core immediately fail the active turn with a classified `auth` error,
  update snapshot `auth_mode` to `usage_billed`, close the session, and refuse
  further turns, per `TASK-134`), and `agy` reads `session/new`
  `_meta.antigravity.tier` as verified evidence for an active `subscription`
  login while reporting `{ "value": "unknown", "evidence": "unverified" }`
  whenever an ambiguous or missing response cannot distinguish auth modes (per
  `TASK-133`, since pure API-key reporting without an active OAuth login
  remains `unobserved` in `docs/protocol/drivers-v2.md`). This behavioral
  change for unconstrained sessions is intentional.
- **Child process environment policy (denylist + managed overrides)**: Instead
  of clearing the full environment (which would break OS keychain, `HOME`,
  and `PATH` lookups required for subscription OAuth), drivers inherit the base
  OS environment and apply an explicit denylist plus managed overrides:
  - Always remove provider billing/API key variables (`OPENAI_API_KEY`,
    `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `CLAUDE_API_KEY`,
    and any driver-specific API-key override variable) and
    `DOLGORAE_ACTOR_TOKEN` on provider child processes (scoped `dolgorae mcp`
    receives its token only via stdin/private-file MCP config `env`, never via
    provider env or argv).
  - **`EPIC-036` `AQUARIUM_CONTEXT` rule**: On **every** provider process spawn
    (session start, session resume, and session-less binary probes such as
    `probe()`, per `TASK-139` Review R3-19), Dolgorae sets `AQUARIUM_CONTEXT`
    only when the session specification supplies a value and removes any
    inherited value otherwise. Once each driver is ported (`TASK-109` for
    Codex, `TASK-112` for Agy, `TASK-115` for Claude),
    `dolgorae-driver-runtime` owns that rule. `TASK-137` in `EPIC-036` records
    the full correlation-context design in planned `ADR-003`.
  - `HC_TERMINAL_ID`: `TASK-105` verified that none of `codex-cli 0.172.0`,
    `claude 2.1.332`, or `agy 1.5.20` emits terminal escape or OSC 7501
    sequences on stdout when inheriting `HC_TERMINAL_ID`. Drivers do not need
    to strip `HC_TERMINAL_ID` for framing safety today, though the shared
    runtime may strip it if a future version pollutes stdout.
- **Plain qualified version lists**: Each driver carries a plain list of
  qualified provider CLI versions. `TASK-105` (`codex-cli 0.172.0`,
  `claude 2.1.332`, `agy 1.5.20`) establishes the direct-CLI characterization
  baseline only; per `TASK-124`, each driver's qualified version list starts
  empty until its live driver verification task (`TASK-127` for Codex,
  `TASK-114` for Agy, `TASK-117` for Claude) passes end-to-end through the
  Dolgorae driver and registers the verified version, and is updated only on
  subsequent verified driver runs. Semver version ranges and compatibility
  profiles are intentionally omitted because local CLI wire protocols change
  behavior even across patch releases (such as `agy 1.5.18`/`1.5.19` vs
  `1.5.20` notification timing), so ranges or profiles would overstate untested
  support and add branching complexity against the 1,500-line driver budget.

#### 7. Denial-Ended Turns

- `dolgorae-core` decides whether a turn ended because a request was denied,
  deriving that state **only when the provider reported `TurnCompleted`
  (`completed`)** together with one or more denied interactions on that turn
  and the absence of a final assistant answer (matching `TASK-105`: Agy ends a
  denied turn with `stopReason: "end_turn"` and no `agent_message_chunk`, while
  Codex `decline` and Claude `deny` with `interrupt: false` return normally and
  Codex `cancel` interrupts).
- Explicit `interrupted` or `failed` terminal statuses always take precedence
  and are never overwritten by denial-ended derivation even if an earlier
  request on the same turn was denied.
- Drivers report a provider-completed turn as `TurnCompleted` (`completed`),
  never fabricating a driver failure for a denied request.

### Rejected Alternatives

1. **Runtime helpers inside `dolgorae-spi`**: Rejected. `dolgorae-spi` is a
   pure contract crate (`traits`, normalized events, error types, and pure
   policy evaluation) depended on by `core`, `api`, `mcp`, and `cli`. Putting
   process supervision, Tokio I/O framing, and child-process spawning in
   `dolgorae-spi` would bloat the contract crate and pull runtime mechanics
   into non-driver layers.
2. **Per-driver deduplication only**: Rejected. Leaving framing, request
   correlation, PGID reaping, binary hashing, and env scrubbing duplicated
   across three ~1,450-line drivers leaves zero headroom under the 1,500-line
   driver budget for `EPIC-034`/`EPIC-035` and causes security invariants
   (API-key scrubbing, `AQUARIUM_CONTEXT`, orphan reaping) to drift across
   providers.
3. **Repository traits over the single SQLite store**: Rejected. Dolgorae has
   one embedded SQLite store (`dolgorae-core`) with no second database backend.
   Trait hierarchies and mock repositories would add boilerplate and line-budget
   cost without buying real substitutability; plain per-aggregate modules keep
   queries direct and testable against temporary SQLite databases.
4. **Replacing public fields in one release coordinated with Gul**: Rejected.
   Big-bang breaking changes couple Dolgorae and Gul release timing, break
   bisectability, and complicate rollback. Additive rollout with explicit
   milestone-based deprecation (`deprecated_since`, `replacement`,
   `removal_condition`) decouples releases safely.
5. **Collapsing the three drivers into a single ACP driver**: Rejected. `TASK-105`
   confirmed that Codex (`app-server` JSON-RPC) and Claude (`stream-json`
   NDJSON) expose richer native capabilities (native `outputSchema`, OS
   sandbox/restricted modes, native `--allowedTools`, non-persistent history)
   and distinct wire semantics that ACP v1 does not standardize; forcing all
   three through ACP would discard verified guarantees and depend on
   third-party translation shims.

### Consequences

- `TASK-107` moves the externally observable contract details into
  `docs/specs/README.md` and reconciles the documentation inconsistencies
  identified during planning.
- `TASK-108` creates `dolgorae-driver-runtime`, updates `tools/check_v2_guards.py`
  to the 9-crate topology and `22,000` / `1,500` / `1,500` budgets, and moves
  shared runtime mechanics out of individual drivers in `EPIC-028`–`EPIC-030`.
- Unconstrained sessions created after `EPIC-028`–`EPIC-030` will no longer
  silently switch to API-key billing when `ANTHROPIC_API_KEY` or sibling keys
  are present in the daemon environment.
- Consumers needing isolated state or separate lifecycles (such as Haeryong)
  run a dedicated `dolgorae serve --home <dir> --socket <path>` daemon instance
  without changing the fixed `~/.dolgorae` default for standard CLI users.

## ADR-003: Aquarium Correlation Context (I5)

- **Status**: Accepted (Decision 4 `D11` and `R3-17` MCP tool-output boundary amended by `ADR-006`)
- **Date**: 2026-11-30
- **Scope**: `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, `dolgorae-cli`, `driver-codex-app`, `driver-claude-wire`, `driver-agy-acp`, and checked protocol contracts (`openapi-v2.yaml`, `mcp-v2.md`, `drivers-v2.md`, `skills/use-dolgorae/SKILL.md`)
- **Normative external reference**: Gul repository (`irootkernel/gul`), `docs/aquarium-interfaces/README.md`, "Aquarium interface set v1" (revision `1.0.0`), commit `a53dd0f35e14e687559f7a7f0cc8e32e719ea712` (I2 §4, I5 §7, §12 Open Item 17, Appendix A decisions D10 to D14, D25, D31, D35)

### Context

Gul is becoming the single Aquarium cockpit frontend and links records across tools using typed references of the form `aq:<tool>:<kind>:<native-id>`. Before `EPIC-036`, Dolgorae exposed session and root session IDs only to the injected `dolgorae mcp --scoped` entry, provider child processes inherited the full `dolgorae serve` environment, and `GET /v2/sessions` filtered only by `parent_session_id`, `root_session_id`, and `status`. Unattended and cockpit callers also need a way to attach correlation references to sessions, find sessions by workspace or reference, and let tools run inside a provider session attribute their own records back to the originating Dolgorae session without turning Dolgorae into a cross-tool aggregator.

### Decision

#### 1. Dolgorae Reference Kinds, Grammar, and Bounds

- Dolgorae defines two reference kinds:
  - `aq:dolgorae:session:<session_id>` (native ID form `sess-<uuidv7>`)
  - `aq:dolgorae:root-session:<session_id>` (native ID form `sess-<uuidv7>`)
- `root-session` names a session and expresses delegation-tree membership. A root session carries both references with the same `session_id`.
- Exported context omits any parent reference because `SessionSnapshot` already exposes `parent_session_id`, `root_session_id`, and `depth`.
- Every accepted reference matches the I5 grammar verbatim:
  `^aq:[a-z][a-z0-9]{0,31}:[a-z][a-z0-9-]{0,31}:[A-Za-z0-9][A-Za-z0-9._-]{0,186}$`
- Fixed bounds apply everywhere: at most `16` references per session record, at most `256` UTF-8 bytes per reference, and at most `4,096` UTF-8 bytes for a serialized `AQUARIUM_CONTEXT` value or `Aquarium-Context` HTTP header.
- References are attribution hints and grant no authority. Dolgorae checks grammar and bounds only, never resolves foreign references, never computes Git references (D12; callers pass `aq:git:*` like any other ref), and keeps `workspace` filtering as an exact canonical path filter.
- A `session_id` is an identifier and not a secret or credential. Because Gul registers one Dolgorae instance in v1 (D14) and references do not name the daemon instance, a reference pointing at a session in another instance stays unresolved.

#### 2. Recording, Immutability, Header Merge, and Child Inheritance

- A session stores caller-supplied references at creation as `context_refs` (up to 16), replacing any separate free-form label. Stored `context_refs` are immutable after creation and persist across `resume`.
- **SQLite storage and indexing (`SCHEMA_VERSION = 2`)**: References live in a normalized `session_context_refs(session_id, position, context_ref)` table with `PRIMARY KEY (session_id, position)`, `UNIQUE (session_id, context_ref)`, `ON DELETE CASCADE`, and index `idx_session_context_refs_ref(context_ref, session_id)`. `sessions(workspace)` gains `idx_sessions_workspace`. Existing `v1` databases migrate in place on open and report `context_refs: []` for prior sessions.
- **`Aquarium-Context` HTTP header on `POST /v2/sessions` (R1-28, R3-18)**: `Aquarium-Context` is an explicit I2/I5 carrier and its references are stored on the created session. The header may appear at most once, must contain visible ASCII (`0x21..=0x7E`, plus an optional single space `0x20` after each comma) within `4,096` raw UTF-8 bytes, and carries up to 16 valid references separated by commas (empty tokens and malformed references fail with `400 BAD_REQUEST`). When a request carries both JSON body `context_refs` and an `Aquarium-Context` header, the combined raw explicit reference count (body count plus header count) is checked against the 16-reference limit before deduplication (failing closed with `400 BAD_REQUEST` if greater than 16); body references then come first in given order, header references follow in given order, and duplicates keep the first occurrence. Non-creation routes treat a valid `Aquarium-Context` header as advisory audit metadata without mutating stored `context_refs`.
- **Delegated child inheritance**: A child session created under an existing `parent_session_id` (via `POST /v2/sessions`, External Host `dolgorae_session_start` with `parent_session_id`, or Scoped Actor `actor_delegate`) inherits its parent's stored non-Dolgorae `context_refs` from SQLite, merged after any explicit `context_refs` supplied on the child request, deduplicated keeping first occurrence and capped at 16 slots (inherited overflow beyond slot 16 is dropped without failing creation). Server-side inheritance reads only the authenticated parent session's stored record and never reads any ambient process environment, so it complies with D13. Excluding parent `aq:dolgorae:*` references prevents confusing an unrelated launcher session with tree lineage already carried in `parent_session_id` and `root_session_id`.
- **Deleted workspace filter behavior**: `GET /v2/sessions?workspace=<path>` canonicalizes an existing path via `fs::canonicalize`. When the target path no longer exists on disk, Dolgorae canonicalizes the longest existing ancestor directory and appends the lexically normalized remaining path segments (without a trailing slash), then matches `sessions.workspace` exactly. Empty filter strings fail with `400 BAD_REQUEST`; valid non-matching paths return an empty list.
- **`GET /v2/capabilities` discovery**: `/v2/capabilities` reports an additive `context_refs` object (`supported: true` and normative limits) so callers can distinguish a correlation-aware daemon from an older daemon that ignores `context_refs`.

#### 3. Ambient Reading, Byte Bound, and Invalid-Shape Rules (D10, D25, R1-26)

- Only the short-lived `dolgorae session start` CLI reads `AQUARIUM_CONTEXT` from its own environment. `dolgorae serve` and `dolgorae mcp` never read `AQUARIUM_CONTEXT` from their launch or process environment (D13); a root session started through MCP carries references only when the caller passes explicit `context_refs`, while a delegated child session created via `parent_session_id` or `actor_delegate` may additionally inherit stored non-Dolgorae references from its parent record in SQLite.
- Merge order is explicit references first (`--context-ref`), then ambient references, deduplicated with first occurrence kept. Any malformed explicit reference or more than 16 explicit references fails closed before calling the daemon.
- **Byte measurement and malformed ambient values (R1-26)**: Incoming ambient `AQUARIUM_CONTEXT` enforces the `4,096`-byte limit on the raw received UTF-8 byte length before JSON parsing (and `Aquarium-Context` HTTP headers enforce `4,096` raw UTF-8 bytes before splitting). Exported `AQUARIUM_CONTEXT` enforces the `4,096`-byte limit on the generated compact JSON UTF-8 byte length `{"v":1,"refs":[...]}` with no extra whitespace. Because every valid I5 reference is unescaped visible ASCII, compact export byte length is deterministic across serializers.
  - If ambient `AQUARIUM_CONTEXT` is non-UTF-8, exceeds `4,096` UTF-8 bytes, fails JSON parsing, is not a JSON object, has `v` missing or not the exact integer `1`, or has `refs` missing or not a JSON array, the variable is ignored as a whole and the CLI emits one diagnostic on stderr. Unknown top-level keys alongside `v` and `refs` are ignored.
  - When `refs` is a JSON array, each element that is not a string, fails grammar or the 256-byte cap, or overflows slot 16 after merging with explicit references is dropped individually while valid elements are kept. Regardless of how many elements are dropped, the command proceeds and emits exactly one diagnostic on stderr.

#### 4. Provider Export, Environment Hygiene, and D11 Boundary (D11, D13, R1-15, R3-19, R3-17)

- **Export composition**: `dolgorae-core` composes `AQUARIUM_CONTEXT` for a session's provider process from the session's own two references (`aq:dolgorae:session:<session_id>`, `aq:dolgorae:root-session:<root_session_id>`) followed by stored non-Dolgorae references in stored order. Stored `aq:dolgorae:*` references (for example, a launching session captured on creation) stay on the record and are omitted from export so readers always see one session and one root session.
- **14-slot and 4,096-byte export caps (D10, R1-26)**: The two reserved slots apply to export only, never to the 16-ref record limit. Export keeps a contiguous prefix of at most 14 stored non-Dolgorae references whose generated compact JSON `{"v":1,"refs":[...]}` fits within `4,096` UTF-8 bytes. At the first reference that would exceed either 14 external slots or `4,096` bytes, that reference and all later ones stay on the record, are omitted from export, and trigger one structured `tracing::warn!` diagnostic in `dolgorae serve`'s log per start or resume. Because Dolgorae's two fixed own references plus 14 maximum-length (`256`-byte) external references serialize to at most `3,775` UTF-8 bytes (`<= 4,096`), `TASK-138` tests exact `4,095`/`4,096`/`4,097`-byte raw UTF-8 vectors on ambient input, while `TASK-139` tests both the real `2 + 14` maximum (`3,775` bytes) and synthetic `4,095`/`4,096`/`4,097`-byte cap boundary vectors against the export byte-cap logic.
- **Provider spawn and MCP injection (D13, R3-19)**: `SessionSpec` and `ResumeSpec` gain an additive `#[serde(default)] env: BTreeMap<String, String>` map. Every provider process spawn in `driver-codex-app`, `driver-claude-wire`, and `driver-agy-acp` (start, resume, and session-less `probe()`) strips inherited `AQUARIUM_CONTEXT` and `DOLGORAE_ACTOR_TOKEN`, never adds any `DOLGORAE_*` variable to the provider environment, and applies `spec.env` on start and resume (leaving `AQUARIUM_CONTEXT` unset when `spec.env` carries none). `dolgorae-core` also places the composed `AQUARIUM_CONTEXT` into `env` of every `McpServerInjection` entry Dolgorae injects so MCP children receive it regardless of provider environment forwarding.
- **Two "provider" boundaries (D11, R1-15)**: The local provider CLI process receives `AQUARIUM_CONTEXT` in its OS environment (D13), whereas prompts, role instructions, digests, idempotency keys, and requests sent to a model provider API never carry correlation references (D11).
- **MCP tool results (Master decision on R3-17 / Open Item 17)**: Model-facing MCP tool results count as forwarding data to a model provider under D11. External Host and Scoped Actor MCP tools therefore omit `context_refs` from returned `SessionSnapshot` JSON payloads (`dolgorae_session_start` still accepts `context_refs` as an input parameter). HTTP `/v2/sessions*` and CLI `dolgorae session *` return full `context_refs`.

### Rejected Alternatives

1. **An opaque external label beside `context_refs`**: Rejected. A second free-form label duplicates `context_refs`, lacks typed cross-tool grammar, and splits filtering between two mechanisms.
2. **A parent reference in exported `AQUARIUM_CONTEXT`**: Rejected. `SessionSnapshot` already returns `parent_session_id`, `root_session_id`, and `depth`; exporting a third Dolgorae reference would consume an extra export slot without adding information Gul does not already read from the snapshot.
3. **Exporting `DOLGORAE_SESSION_ID` and `DOLGORAE_ROOT_SESSION_ID` to provider processes**: Rejected. Tool-specific ambient variables fragment cross-tool correlation across Aquarium; `AQUARIUM_CONTEXT` is the single ambient variable (D13), and Dolgorae never adds any `DOLGORAE_*` variable to provider environments and strips inherited `DOLGORAE_ACTOR_TOKEN` on every spawn (matching `ADR-002`).
4. **An MCP server reading `AQUARIUM_CONTEXT` from its launch environment**: Rejected. Long-lived MCP servers handle unrelated requests after launch; reading their startup environment would silently misattribute work across tasks and sessions (D13).
5. **A Dolgorae surface relaying another tool's observations**: Rejected. Dolgorae is the agent actor runtime, not an aggregator; Gul aggregates cross-tool observations directly from each owning tool.

### Consequences

- `ADR-003` is additive to `ADR-001` and aligns with `ADR-002` Decision 6 (which hands `AQUARIUM_CONTEXT` spawn ownership to `dolgorae-driver-runtime` once drivers are ported in `EPIC-028` through `EPIC-030`).
- `TASK-138` implements core validation/storage/filters, HTTP/MCP/CLI surfaces, and updates `openapi-v2.yaml`, `mcp-v2.md`, and `skills/use-dolgorae/SKILL.md`.
- `TASK-139` adds SPI `env`, core export composition, minimal driver spawn hygiene within each driver's 2,200-line budget, and updates `drivers-v2.md`.
- `TASK-140` adds isolated black-box E2E coverage and records authorized live CLI propagation observations in `drivers-v2.md`.
- Existing Gul v2 consumers require no change because all response additions are additive and only provider child environment scrubbing changes for sessions that supply no references.

## ADR-004: Expanding Dolgorae v2 to a 10-Crate Workspace with `driver-grok-acp`

- **Status**: Accepted (Decision 3 amended by `ADR-006`)
- **Date**: 2026-12-16
- **Scope**: Workspace layout and mechanical guards (`tools/check_v2_guards.py`), `dolgorae-driver-runtime`, `driver-grok-acp`, `dolgorae-cli`, and canonical documentation (`docs/architecture/README.md`, `docs/protocol/drivers-v2.md`, `docs/roadmap/README.md`, `docs/specs/README.md`, `AGENTS.md`, `README.md`, `skills/use-dolgorae/SKILL.md`)
- **Amends**: `ADR-001` Decisions 1 and 3; `ADR-002` Amendments 1 and 4 and Decision 6

### Context

On 2026-11-30, Cursor CLI (`cursor-agent`) and Grok CLI (`grok 1.0.x`) were unified into **Grok Build CLI v2.0** (`grok 2.0.21 [unified]`), superseding standalone `cursor-agent`. Live characterization in `TASK-144` (`docs/protocol/drivers-v2.md` §3a and §4.4) confirmed that `grok 2.0.21` exposes a Tier-1 structured ACP v1 JSON-RPC 2.0 stdio protocol via `grok agent --no-leader stdio` with subscription authentication (`grok whoami --format json`, `grok about --json`), native `session/new`, `session/set_model`, `session/set_config_option` (`reasoning_effort`), `session/prompt`, `session/cancel`, `session/resume`, `session/close`, `session/request_permission`, stdio MCP injection, and `AQUARIUM_CONTEXT` forwarding into both shell commands and injected stdio MCP servers.

### Decision

1. **10-Crate Workspace Membership**: Expand Dolgorae v2 from 9 to 10 workspace crates by adding `crates/drivers/driver-grok-acp` (`driver_id = "grok-acp"`, default binary `"grok"`, override `DOLGORAE_GROK_BIN`) following the uniform five-module layout (`lib`, `launch`, `protocol`, `translate`, `session`) within the existing `<= 2,200` physical production line budget per `driver-*` crate.
2. **Mechanical Guard Updates (`tools/check_v2_guards.py`)**:
   - Add `"driver-grok-acp"` to `EXPECTED_DRIVER_CRATES` (10 exact workspace crates).
   - Add `grok` (`\bgrok\b`, case-insensitive) to `BANNED_TERM_PATTERNS` so `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, and `dolgorae-driver-runtime` remain strictly provider-neutral.
   - Keep `CORE_GROUP_BUDGET = 22,000`, `DRIVER_RUNTIME_BUDGET = 2,000`, and `DRIVER_BUDGET = 2,200` unchanged.
3. **Extended Subscription-Only API-Key Scrubbing**: Add `XAI_API_KEY` and `CURSOR_API_KEY` to `DENIED_API_KEY_ENV_VARS` in `dolgorae-driver-runtime` (observed live on `grok 2.0.21` that `CURSOR_API_KEY` overrides cached OAuth credentials immediately).
4. **Honest Constraint Reporting on `grok 2.0.21`**: Live `TASK-144` probes showed that top-level `--tools`, `--sandbox`, `--disable-web-search`, `--no-subagents`, `--no-memory`, and `GROK_HOME` do not remove built-in tools, user hooks, or ambient user MCP servers inside `grok agent --no-leader stdio`, and `session/new` connects MCP servers asynchronously without rejecting nonexistent binaries synchronously. Therefore `driver-grok-acp` sets `supports_caller_mcp_attach_verification() -> false`, fails closed (`DriverError::Unsupported`) when `required: true` is requested for unenforceable constraints, and reports them honestly as `unverified` when `required: false`.

### Rejected Alternatives

1. **Separate `driver-cursor-acp` crate for legacy `cursor-agent`**: Rejected. Legacy `cursor-agent` is merged into and superseded by unified `grok 2.0.21`; maintaining a separate crate for a deprecated CLI adds permanent guard and testing overhead with no forward path.
2. **Shared ACP helper crate between `driver-agy-acp` and `driver-grok-acp`**: Rejected. Extracting an ACP crate would violate `ADR-002`'s strict 2-layer driver dependency rule (`driver-*` may depend only on `dolgorae-spi` and `dolgorae-driver-runtime`), would leak `acp` into `dolgorae-driver-runtime` (which stays protocol-neutral at `1,995 / 2,000` lines), and would conflate Agy-specific quirks (`thought_level`, flat `mcp_<server>_<tool>`, `--gemini-dir`) with Grok-specific quirks (`reasoning_effort`, `MCPTool`/`<server>__<tool>`, `stopReason: "cancelled"` without `cancellationCategory` on permission denial, `grok whoami`/`about`).
3. **Embedding `zcode` or bundling `driver-zcode-app` in this ADR**: Deferred. `zcode` (`zcode app-server`) is an independent provider decision and remains out of scope for `ADR-004` / `EPIC-038`. (Resolved by `ADR-005`.)

### Consequences

- `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, and `dolgorae-mcp` require zero production changes.
- All four Tier-1 drivers (`codex-app`, `claude-wire`, `agy-acp`, `grok-acp`) share one `dolgorae-driver-runtime`, one 18-scenario conformance suite, and one 4-driver black-box `activity_status` parity suite.

## ADR-005: ZCode App-Server Driver (`driver-zcode-app`), Credential Boundary, and Driver Line Budget

- **Status**: Accepted (Decisions 3, 5, 6, 8, and 9 amended by `ADR-006`)
- **Date**: 2026-12-20
- **Scope**: Workspace layout and mechanical guards (`tools/check_v2_guards.py`), `driver-zcode-app`, `dolgorae-cli`, and canonical documentation. `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, and `dolgorae-driver-runtime` need no change.
- **Amends**: `ADR-001` Decisions 1 and 3 (and supersedes its third Rejected Alternative); `ADR-002` Amendments 1 and 4 and Decision 6; resolves `ADR-004` Rejected Alternative 3

### Context

ZCode Desktop ships a local agent runtime, `zcode.cjs`, whose `app-server --stdio` mode speaks ZCode Protocol v1: newline-delimited JSON requests, responses, and notifications over stdio. `TASK-148` characterized `zcode 0.18.4` inside `ZCode.app 4.2.1` (`docs/protocol/drivers-v2.md` §3b and §4.5). The protocol covers sessions, streaming, approvals, questions, interrupts, resume, and MCP injection without a PTY.

It differs from the other four providers in one important way. The app-server does not log itself in. The host must supply the Z.AI Individual Coding Plan key on request, and ZCode Desktop stores that key encrypted under a macOS Keychain item. Dolgorae therefore has to handle a provider credential for the first time, so this ADR fixes that boundary before any code is written.

### Decision

#### 1. Accept ZCode Protocol v1 as a Tier-1 protocol

This supersedes the `ADR-001` rejected alternative "Embedding `zcode` or proprietary harness runtimes" for one case: Dolgorae may launch the `app-server` of a ZCode installation that the user already has. Dolgorae still embeds, bundles, patches, and redistributes no provider runtime. The protocol is not publicly documented, so `docs/protocol/drivers-v2.md` is its checked description, only exact versions are qualified, and an unqualified version is reported as such. `ADR-004` Rejected Alternative 3 deferred this decision and is resolved here.

#### 2. Eleventh crate, module layout, and driver budget

- Add `crates/drivers/driver-zcode-app` (`driver_id = "zcode-app"`) as the 11th workspace crate. `zcode` is already a banned term in the isolated crates and stays one. No new external crate is added.
- Raise `DRIVER_BUDGET` from `2,200` to **`5,000`** physical production lines for every `driver-*` crate. The first limit of `4,000` left too little room for the constraint code of `TASK-150`, and a line count never justifies compressed code. The core group (`22,000`) and `dolgorae-driver-runtime` (`2,000`) budgets stay. Readable structure takes priority over line counts; credential and catalog handling have no counterpart in the other drivers.
- Keep the five uniform modules `lib`, `launch`, `protocol`, `session`, and `translate`, and give every other responsibility its own file: `install` and `constraints` for the launch, `credentials`, `decrypt`, `signature`, and `redaction` for the key, `catalog` for the provider files, and `interactions` and `turns` for the session.
- Rejected: squeezing the driver into `2,200` lines, and moving ZCode logic into the shared runtime or SPI.

#### 3. Launch, probe, and binary identity

- **Command**: `<bundle>/Contents/MacOS/ZCode <bundle>/Contents/Resources/glm/zcode.cjs app-server --stdio` with `ELECTRON_RUN_AS_NODE=1`. The variable is mandatory on every spawn, because without it the same executable opens the Desktop GUI.
- **Precedence**: `DOLGORAE_ZCODE_BIN`, then `DOLGORAE_ZCODE_APP_BUNDLE`, then `/Applications/ZCode.app`. `DOLGORAE_ZCODE_BIN` names one executable run as `<bin> app-server --stdio` and `<bin> --version`; it replaces only the launched command. The catalog and the decryption helper always come from the bundle. **Setting `DOLGORAE_ZCODE_BIN` means trusting that program**: it is launched without the signature check and receives the Coding Plan key when it asks for it. A variable that is set but unusable is an error and never falls through to the next choice.
- **Probe**: run the same command with `--version` in place of `app-server --stdio`, under the Decision 8 environment. When the command comes from the bundle, the Decision 5 signature check runs first. A failed check makes the driver unavailable, with the failed step as the reason. It is no error of the probe, because that would hide all other drivers from `dolgorae driver list` (`TASK-152`). The command prints `0.18.4`, takes about 0.6 s, writes no files, and opens no window.
- **Identity**: the hashed `driver_binary` file is `zcode.cjs` (or the `DOLGORAE_ZCODE_BIN` file), because it holds the agent behavior; `Contents/MacOS/ZCode` is a small Electron launcher. `start_session()` uses the same `--version` result as `probe()`, cached by that SHA-256, so an app update in place forces a new version check.
- **Qualified version token**: `0.18.4`, the `zcode.cjs` version. `4.2.1` is recorded in documentation only. `QUALIFIED_VERSIONS` stays empty until `TASK-151` passes. Rejected: `4.2.1` as the token, because it names the Desktop shell and the app-server protocol never reports it.

#### 4. Private provider configuration

Both provider files are always set, as `0600` files in a `0700` private temporary directory that lives as long as the process. With only one of them set, ZCode either fails or writes a refreshed catalog of its own.

- **Catalog** (`ZCODE_BUILTIN_PROVIDER_CONFIG_FILE`): copy the catalog inside the bundle and ignore the Desktop cache. The bundle must pass the Decision 5 signature check before the copy, on every start and resume, whatever the launch override or credential format. The catalog decides which host receives the Coding Plan key, and the bundled file is covered by the app signature while the cache is an unsigned user-writable file. On 4.2.1 both copies have revision 53, and ZCode's own rule then also picks the bundled one. The cost is that models published only to the cache appear after the next app update.
  Rejected alternative, kept as the fallback if Master wants cached catalogs: consider only the cache directory named after the installed app version (never `0.0.0-dev` or older versions), take the highest integer `revision`, and let the bundle win ties.
- **Personal providers** (`ZCODE_PERSONAL_PROVIDER_CONFIG_FILE`): an empty private file. Live, `zai-api/GLM-5.4` was then rejected at both `session/create` and `session/setModel`, so a usage-billed provider cannot be selected. The driver also rejects any requested model whose provider is not `account:zai-individual-coding-plan`. Rejected: copying the user's file, which brings API-key providers back.

#### 5. Credential boundary

- **Read-only targets**: `~/.zcode/v2/setting.json` and `~/.zcode/v2/credentials.json`, plus the files of the app bundle. The driver never writes under `~/.zcode`, never writes a Keychain item or changes its access list, and never copies `credentials.json`.
- **Selection**: `setting.json` must select `providerFamilyDomain == "zai"` and `providerFamilyConnectionSelections.zai.kind == "individual-coding-plan"`. Exactly one credential entry must match `account-provider:coding-plan:account:zai-individual-coding-plan:account:<account>:api-key`. Zero or several matches fail. The driver never reads the other entries' values into its own types.
- **Encrypted value (`enc:v2:os:`)**: decrypt with the ZCode executable itself (`ELECTRON_RUN_AS_NODE=1`, `-e <fixed script>`), because the Keychain item trusts that signed application. The script in `argv` contains no secret. The request goes in on stdin and the key comes back on stdout, both private pipes. The helper gets a cleared environment holding only `ELECTRON_RUN_AS_NODE`, the real `HOME`, and `PATH`; `spec.env` and correlation variables never reach it. Its stderr is discarded, also on failure, and is never logged or returned; each failing step has one fixed error text. It must not use the shared `drain_stderr_stream`, which logs stderr text at debug level. It checks the key fingerprint stored in the value before decrypting. Live, it took 70 to 115 ms, showed no macOS prompt, and wrote nothing to stderr.
- **Other formats**: a value without an `enc:` prefix is used as plaintext, as ZCode does. **`enc:v1:` fails closed**, and so do `enc:v2:env:` and any unknown `enc:` form. No `enc:v1:` entry exists on the characterized install, so support could not be verified, and its key is derived from public machine facts. Rejected: decrypting `enc:v1:` through the same pipe with `node:crypto`. It is possible without a new crate, but it would ship an untested credential path.
- **Signature check**: on every start and resume, before the driver copies the catalog, runs the helper, or launches from the bundle, it runs `/usr/bin/codesign --verify --strict -R <requirement> <bundle>`, where the requirement pins `identifier "dev.zcode.app"`, the Apple Developer ID chain, and Team ID `8A5X4JJ39T`. A wrong Team ID and a one-byte change to `zcode.cjs` both failed live. `--ignore-resources` must not be used, because it accepted the modified copy. The check takes about 0.2 s.
  This check is mandatory and fails closed, but it is **a sanity check, not a trust boundary**: the app can be replaced between the check and the launch (TOCTOU), and a process running as the same user can already read what the user can read. A program named by `DOLGORAE_ZCODE_BIN` is launched without this check and then receives the plan key on request, so whoever sets the variable decides who gets the key. The bundle is still checked in that case, also for a plaintext credential, because its catalog decides where the key is sent.
  Offline tests use fake bundles that cannot pass this check. They need a replaceable check that is compiled only with a `test-support` feature enabled only through dev-dependencies. Cargo also puts that feature into the `dolgorae` binary it builds for the CLI end-to-end tests, so even there the real check stays the default and only an explicit test switch replaces it. A normal build contains no such switch, so no environment variable or option can turn the check off. `TASK-149` builds this and proves that a normal build rejects a fake bundle.
- **Failure**: a missing file, unselected plan, missing or ambiguous entry, failed signature check, helper error, helper timeout (10 s, for example a locked Keychain or an unanswered prompt), fingerprint mismatch, or unsupported format fails session creation or resume with `DriverErrorKind::Auth`. There is no fallback to another credential, provider, or environment variable. Error text names the failed step and never includes file contents or helper output.

#### 6. Secret lifetime and what zeroization covers

- The key is resolved once per session start or resume and kept only in that session's memory, because ZCode asks for it before every model request. It is dropped on close and after a turn fails with reason `auth_failed`; the next turn then resolves it again. There is no process-wide or on-disk cache.
- The driver holds the key in a type whose `Debug` output is redacted, and overwrites its own buffer on drop. This is best effort: `unsafe_code` is denied, so volatile writes are unavailable. Copies inside `serde_json::Value`, tokio and pipe buffers, the allocator, and the ZCode process are not covered, and the documentation must not claim otherwise.
- The raw `interaction/requestProviderRuntimeHeaders` reply, helper stdout, and provider `error.data` (which contains local paths) never reach logs, events, errors, or raw payloads. `TASK-149` proves this with a canary secret.

#### 7. Auth evidence and reverse requests

- `auth_mode` is `subscription` with evidence `provider_reported`. Here that means the login selected in ZCode's own settings plus a matching stored credential, because the protocol has no auth report. It does not prove that the plan is still valid. An invalid key appeared only on the first turn, as HTTP 401 with reason `auth_failed`; real key expiry is `unobserved`. A missing login fails as `login_required`, and any other connection kind is rejected before spawn.
- `provider/updateAccountConfig` answers `received` even for a wrong catalog revision or an unentitled account. The driver treats only a successful `session/create` as confirmation.
- The key is sent only when `providerId` is `account:zai-individual-coding-plan` and `accountAccess.mode` is `individual-coding-plan`. Anything else gets `headersApplied: false`.
- Reverse-request replies carry provider auth or preference data only, never `AQUARIUM_CONTEXT`, Dolgorae IDs, or `DOLGORAE_*` values (`ADR-003` D11). `askUserQuestionAutoResolutionEnabled` is always answered `false`; otherwise ZCode answers questions by itself. Unknown reverse requests get `-32601`.

#### 8. Environment hygiene

Inside `driver-zcode-app`, via `ChildEnvPolicy::deny_key` and with no shared-runtime change, strip the shared denylist plus `ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_BASE_URL`, `OPENAI_BASE_URL`, `GOOGLE_GENERATIVE_AI_API_KEY`, `AI_GATEWAY_API_KEY`, `VERCEL_OIDC_TOKEN`, `NODE_OPTIONS`, and every inherited variable that starts with `ZCODE_`, `ZAI_`, `BIGMODEL_`, or `GLM_`. Live, bogus values for seven of these did not override the Coding Plan login, but they did reach shell commands. The prefix rule matters because `ZCODE_RUNTIME_ENV` and `ZCODE_CREDENTIAL_SECRET` change where ZCode reads configuration and credentials. `docs/protocol/drivers-v2.md` §4.5 lists every audited variable and its evidence.

#### 9. Approval gate, isolation, and constraints

- The driver always uses mode `build` and never answers with a lasting grant or echoes `permissionUpdates`. `yolo` and `guarded` skip prompts, and `edit` approves workspace writes by itself. A session that was continued in ZCode Desktop can come back in such a mode, so a resume resets it to `build` and fails unless ZCode confirms that. The reset also saves `build` as ZCode's default mode for that project (static). Rejected: refusing such a resume, because the session could then not continue in Dolgorae until the user changed its mode in ZCode. A prompt that starts with `/rewind` or `/fork` makes ZCode restore or delete workspace files without asking the host, also in a read-only session (static), so the driver refuses such a turn, and also role instructions that start this way, because they come before the first prompt.
- Three things approve a tool call without asking Dolgorae: a user-level `PreToolUse` hook, a project grant saved in the session database, and a user-level agent profile whose `permissionMode` runs its subagent in `yolo` or `edit` (static, found in `TASK-149`). All of them live under `HOME`, and `HOME` is the only control that excludes them. ZCode itself also approves `WebFetch` for a built-in list of documentation sites, and `Write` and `Edit` for files under `<workspace>/.zcode/workflow-drafts` (static, found in `TASK-151`). No setting turns that off, so a session that keeps these tools can use them there even when every request is denied. An enforced `network_access: false` removes `WebFetch`. Every read-only session removes `Write` and `Edit` with a denylist, also without any constraint (`TASK-152`). That list alone proves no constraint, because a shell command that a user hook approves can still write. A permission setting in the project config did not approve anything; the same setting at user level had no effect either, so there was no positive control. In the private `HOME`, workspace hooks did not run and workspace MCP servers stayed untrusted; a workspace the user already trusted in ZCode was not tested.
- **A default session, without `config_isolation`, starts the user's own MCP servers and hooks and uses the user's agent profiles, and such a hook or profile can approve a call that Dolgorae would have denied.**
- `config_isolation` therefore starts ZCode with a private `HOME` and bundled plugins disabled. Two costs follow. Shell commands also see the private `HOME`, and the session cannot be resumed after close because its database is removed, so the driver reports `resume = false` for it. Sessions that do not request isolation keep the real `HOME`, where history and resume work as in ZCode (live, `TASK-151`).
- Constraints that rely on the approval prompt (`write_scope`, `read_roots`) are enforced only together with `config_isolation` and with `Bash` and `Agent` removed under the tool-removal rule below. `Write` and `Edit` both asked the host inside the workspace, in a read root, and outside, and denial held; write prompts from a subagent were not observed. Otherwise they follow the normal rule: `required: true` fails, `required: false` reports `unverified`.
- Constraints that rely on tool removal (`tool_surface`, `network_access: false`) need an exact allowlist, or a denylist together with `config_isolation` on the characterized version `0.18.4`. ZCode never asks the host about a tool that an allowlist names (live, `TASK-151`). An allowlist may therefore name only tools that need no approval anyway: `Glob`, `Grep`, `Read`, and `WebSearch`. Every other tool restriction uses a denylist and so needs `config_isolation`. These constraints are decided before the session is created: an allowlist also excludes tools that a later version adds, and a denylist does not, so on any other version a denylist means `Unsupported` when required and `unverified` when optional. This is separate from `QUALIFIED_VERSIONS`. `toolCount` is only a secondary check. An empty allowlist leaves no tools. `WebSearch` stays when `web_search: true` is requested.
- `supports_caller_mcp_attach_verification()` remains `false` (advertised as `features.caller_mcp_attach_verification: false`, `TASK-153`), so caller-supplied MCP servers are refused by default (`require_mcp_attach_verification: true`) as on Agy and Grok. `mcp/list` looked like a way to verify them, but it opens its own connection and says nothing about the session's. When a caller explicitly opts in with `require_mcp_attach_verification: false`, `driver-zcode-app` forwards caller `mcp_servers` (including `AQUARIUM_CONTEXT`, enforcing `validate_mcp_server_names` so `mcp__<server>__<tool>` parsing stays unambiguous, preserving `WaitForMcpServers`, and applying the silent `allow` rule) and reports `effective_settings.mcp_servers.evidence = "unverified"` (`attached: true` meaning declared-and-forwarded, `tool_count: 0` meaning unknown, `runs_outside_provider_sandbox: true`). Because non-empty `mcp_servers` switches tool filtering from `ToolList::Allow` to `ToolList::Deny`, enforced (`required: true`) `tool_surface`, `network_access: false`, or `web_search: false` requires `config_isolation: { value: true, required: true }` on `0.18.4`, and enforced `write_scope` or `read_roots` requires both `config_isolation: { value: true, required: true }` and `Bash` removal (`Agent` is removed automatically under `ToolList::Deny`). The internal mailbox server still works under default settings.
- Rejected: a private `HOME` for every session, because it would break resume and change `git`, `ssh`, and toolchain behavior in shell commands. Also rejected: linking the real session database into the private `HOME`, because saved grants would return with it.

### Rejected Alternatives

1. **Drive ZCode through Herdr or a PTY**: Rejected. The structured protocol covers every lifecycle event.
2. **Ask the user for a separate Z.AI API key**: Rejected. It is usage-billed, and Dolgorae supports subscription logins only.
3. **Read the Keychain item from Dolgorae directly**: Rejected. It needs a new crate or the `security` tool, and it would trigger an access prompt or an access-list change for a new application.
4. **Let the app-server use its own stored login**: Rejected. The app-server requests auth from its host, and refusing that request failed the turn.

### Consequences

- `TASK-149` raises the guard to 11 crates and `4,000` lines per driver, and implements Decisions 1 to 8. `TASK-150` raises the driver budget to `5,000` and implements Decision 9. `TASK-151` qualifies `0.18.4`.
- Dolgorae's daemon now holds one provider key in memory while a ZCode session is open. No other driver does this.
- The driver supports macOS on Apple silicon only, because the credential helper and the app layout were characterized only there.
- A ZCode update can change the protocol, the credential format, or the signing identity without notice. A changed credential format or signing identity fails closed. A changed protocol does not: the driver only reports the new version as unqualified, and it needs a new characterization.

## ADR-006: Phase 1 Operational Containment, ZCode Diagnostics, and Smart MCP Defaults

- **Status**: Accepted
- **Date**: 2026-12-27
- **Scope**: `dolgorae-driver-runtime`, all five Tier-1 drivers (`driver-codex-app`, `driver-claude-wire`, `driver-agy-acp`, `driver-grok-acp`, `driver-zcode-app`), `dolgorae-core`, `dolgorae-mcp`, `dolgorae-cli`, `tools/check_v2_guards.py`, and checked protocol/skill contracts (`EPIC-042` / `TASK-163`..`TASK-165`, target release `dolgorae v0.2.1`)
- **Amends**: `ADR-002` Decisions 5 and 6; `ADR-003` Decision 4 (`D11` and `R3-17`); `ADR-004` Decision 3; `ADR-005` Decisions 3, 5, 6, 8, and 9

### Context

Post-`EPIC-041` architecture and operational review ahead of Sync Window 1
(`M-04A`, `dolgorae v0.2.1`) identified three high-friction over-containment and
debuggability defects across the five shipped Tier-1 drivers and core/MCP
surfaces:

1. **Over-broad child environment scrubbing**: `dolgorae-driver-runtime`
   unconditionally stripped all seven provider API-key variables
   (`DENIED_API_KEY_ENV_VARS`) from every driver subprocess, and
   `driver-zcode-app` additionally stripped general developer and runtime
   variables (`NODE_OPTIONS`, `VERCEL_OIDC_TOKEN`, `AI_GATEWAY_API_KEY`,
   `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, `GLM_*`, `ZAI_API_KEY`,
   `BIGMODEL_API_KEY`) that `TASK-148` live/static characterization had already
   shown do **not** override ZCode's Z.AI Individual Coding Plan login. In
   normal developer workspaces, stripping foreign API keys and runtime
   variables broke child test suites and build scripts invoked by the agent,
   while keeping `CLAUDE_API_KEY` inside `dolgorae-driver-runtime` required a
   special banned-term guard exemption and left only 5 lines of production
   headroom (`1,995 / 2,000`).
2. **`driver-zcode-app` diagnostic blindness, uncached `codesign`, Keychain
   override exposure, and `0.18.4` patch brittleness**:
   - `launch.rs` discarded app-server `stderr` to `tokio::io::sink()`, hiding
     Electron/Node startup crashes (while `decrypt.rs` must continue keeping
     helper failure diagnostics fixed-text allowlisted because no `PlanKey`
     exists yet on initial Keychain decryption failure).
   - Once `KeyHolder::drop_key` dropped a rejected `PlanKey`,
     `redaction.rs` latched `dropped_one = true` and overwrote every subsequent
     JSON-RPC and turn error message in that session with a fixed `WITHHELD`
     string and `"unknown"` error code.
   - `/usr/bin/codesign --verify --strict` (~200 ms) ran uncached on every
     `probe()`, `start_session()`, and `resume_session()` call (twice on a cold
     `POST /v2/sessions`), while setting `DOLGORAE_ZCODE_BIN` still allowed the
     driver to decrypt real macOS Keychain `enc:v2:os:` credentials and hand
     the decrypted `PlanKey` to an unsigned override executable.
   - `constraints.rs` locked `ToolList::Deny` enforcement to exact
     `zcode_version == "0.18.4"`, causing any `0.18.x` patch update to
     downgrade or reject constrained sessions, and `session.rs` refused
     `/rewind` and `/fork` even on unconstrained interactive `workspace_write`
     sessions.
3. **Hostile caller-MCP defaults, MCP `context_refs` asymmetry, and opaque
   schema errors**:
   - Defaulting `CreateSessionRequest.require_mcp_attach_verification` to
     `true` across all drivers caused caller-supplied `mcp_servers` requests to
     fail with `501 DRIVER_UNSUPPORTED` out of the box on three of the five
     drivers (`agy-acp`, `grok-acp`, `zcode-app`), even though `effective_settings.mcp_servers.evidence`
     already distinguishes `"unverified"` launch forwarding from synchronous
     verification.
   - `dolgorae-mcp` stripped `context_refs` from returned `SessionSnapshot`
     payloads under `ADR-003` R3-17, breaking 1:1 snapshot parity across HTTP,
     CLI, and External Host / Scoped Actor MCP orchestrators.
   - `dolgorae-core/src/schema.rs` omitted observed lengths, counts, and
     numeric values from validation errors, impeding `OUTPUT_SCHEMA_MISMATCH`
     diagnosis even when no raw string value would be exposed.

### Decision

#### 1. Scoped Per-Driver Auth-Override Environment Scrubbing (Amends `ADR-002` Decision 6, `ADR-004` Decision 3, `ADR-005` Decision 8)

- **Shared runtime scope**: `dolgorae-driver-runtime` (`ChildEnvPolicy`) strips
  only Dolgorae's own control variables (`DOLGORAE_ACTOR_TOKEN` and inherited
  `AQUARIUM_CONTEXT`), blocks any `DOLGORAE_*` override, and applies the
  session-composed `AQUARIUM_CONTEXT` when present (`EPIC-036`). The global
  `DENIED_API_KEY_ENV_VARS` array, `is_denied_api_key_env`, and unused
  `ChildEnvPolicy::apply_to_std` are removed from `dolgorae-driver-runtime`,
  and `DRIVER_RUNTIME_EXEMPT_PATTERN` (`\bCLAUDE_API_KEY\b`) is retired from
  `tools/check_v2_guards.py`.
- **Per-driver auth/endpoint override denylists**: On `probe()`, pre-session
  auth checks, `start_session()`, and `resume_session()`, each driver strips
  only the environment variables that override or redirect **that provider's
  own** subscription login, credential store, or service endpoint (from both
  inherited parent env and `SessionSpec.env` / `ResumeSpec.env`):
  - `driver-codex-app`: `OPENAI_API_KEY`.
  - `driver-claude-wire`: `ANTHROPIC_API_KEY`, `CLAUDE_API_KEY`,
    `ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`,
    `CLAUDE_CODE_USE_VERTEX`, `CLAUDE_CODE_USE_FOUNDRY`.
  - `driver-agy-acp`: `GEMINI_API_KEY`, `GOOGLE_API_KEY`,
    `GOOGLE_GENAI_USE_VERTEXAI`.
  - `driver-grok-acp`: `XAI_API_KEY`, `CURSOR_API_KEY`.
  - `driver-zcode-app`: every `ZCODE_*` variable; every `ZAI_*` variable
    containing `_OAUTH_` or ending in `_BASE_URL` (covering `ZAI_OAUTH_*`,
    `ZAI_BUSINESS_BASE_URL`, and their `ZAI_PRODUCTION_*` / `ZAI_TEST_*`
    forms); and every `BIGMODEL_*` variable ending in `_BASE_URL`. Unrelated
    provider keys, `ZAI_API_KEY`, `GLM_API_KEY`, `BIGMODEL_API_KEY`,
    `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, `AI_GATEWAY_API_KEY`,
    `VERCEL_OIDC_TOKEN`, and `NODE_OPTIONS` are preserved (`ZCODE_PERSONAL_PROVIDER_CONFIG_FILE`
    remains bound to an empty private file and non-Coding-Plan models remain
    rejected). The `decrypt.rs` Keychain helper continues using `env_clear()`
    with only `ELECTRON_RUN_AS_NODE`, `HOME`, and `PATH`.
- **No `env_isolation` constraint field**: Dolgorae adds no
  `SessionConstraints.env_isolation` wire field in v2.

#### 2. `driver-zcode-app` Redacted Diagnostics, Fingerprint-Cached `codesign`, `DOLGORAE_ZCODE_BIN` Keychain Refusal, `0.18.x` Denylist Range, and Scoped `/rewind` · `/fork` (Amends `ADR-005` Decisions 3, 5, 6, and 9)

- **Redacted bounded app-server `stderr` & allowlisted helper errors**:
  `driver-zcode-app` replaces `discard_stderr` on the app-server (`launch.rs`)
  with a newline-framed bounded tail buffer (`<= 8 KiB`). Each complete line up
  to `64 KiB` is scrubbed (`"<redacted>"`) against **all session secrets**—active
  and dropped `PlanKey` values in `KeyHolder`, `DOLGORAE_ACTOR_TOKEN`, and every
  non-empty value in `spec.mcp_servers[*].env` (scrubbing raw values, every
  non-empty line component of multi-line values, and their JSON-escaped string
  forms so quotes, backslashes, and multiline secrets serialized into
  `session/create` cannot bypass line-by-line matching, protecting
  `docs/specs/README.md` §13.6)—before insertion; any line exceeding `64 KiB`
  or any diagnostic text whose safe redaction cannot be assured is discarded
  whole rather than prefix-truncated so split secrets cannot leak across a
  boundary. In `decrypt.rs`, because no
  `PlanKey` exists yet when initial Keychain decryption fails, helper failures
  retain fixed allowlisted error classifications and messages under the existing
  `10 s` `kill_on_drop(true)` timeout and **never** forward arbitrary raw helper
  `stderr` or `stdout` bytes into errors, logs, or events.
- **Rolling zeroizing dropped-key redaction**: `KeyHolder` replaces the
  permanent `dropped_one` / `WITHHELD` latch and `"unknown"` error-code
  clobbering with a bounded, deduplicated `VecDeque<PlanKey>` (up to 8 distinct
  `Zeroizing<String>` entries per session; failing closed with
  `DriverErrorKind::Auth` if >8 distinct keys are rejected in one session so no
  dropped key is ever evicted while the session remains open). Outbound errors,
  events, payloads, and `stderr` tails scrub exact substrings of both the active
  key and any dropped keys to `"<redacted>"` while preserving real provider
  error messages and error codes.
- **In-memory content-hashed `BundleFingerprint` `codesign` cache**:
  `ZcodeAppDriver` caches the last verified `AppBundle` fingerprint (`bundle.root`
  canonical path plus content SHA-256 digests of `bundle.executable`,
  `bundle.catalog`, `bundle.keyring_module`, and `zcode.cjs`) in memory across
  `probe()`, `start_session()`, and `resume_session()`. Before reusing a cached
  result, the driver recomputes the live content-hashed `BundleFingerprint`; any
  missing/unreadable file or content-digest change (including same-inode,
  same-mtime, same-length tampering) clears the cache to `None` and runs
  `/usr/bin/codesign --verify --strict` under the existing `10 s`
  `kill_on_drop(true)` timeout (leaving the cache `None` and failing closed on
  error or timeout). This optimization preserves the `ADR-005` sanity-check
  classification (not a TOCTOU-free OS trust boundary).
- **Fail-closed `DOLGORAE_ZCODE_BIN` Keychain boundary**: Setting
  `DOLGORAE_ZCODE_BIN` (`!install.command.is_from_bundle()`) no longer permits
  decrypting `enc:v2:os:` macOS Keychain credentials. `CredentialSource`
  preserves `allow_keychain = install.command.is_from_bundle()` and enforces the
  refusal inside `read_key()` on **every** credential resolution (session start,
  resume, and mid-session `resolve_again()` re-authentication) before spawning
  the decryption helper, failing closed with `DriverErrorKind::Auth`
  (`native_code = "override_keychain_disallowed"`) and zero bypass environment
  variable. Offline tests using `DOLGORAE_ZCODE_BIN` continue using plaintext
  credentials inside isolated `HOME` fixtures, while custom signed app bundles
  use `DOLGORAE_ZCODE_APP_BUNDLE`.
- **`0.18.x` patch-compatible `ToolList::Deny` gate with secondary isolated
  `toolCount` check & explicit residual**: `constraints.rs` treats strict
  3-part SemVer `>= 0.18.4, < 0.19.0` (rejecting pre-release and build
  suffixes) as characterized for `ToolList::Deny` enforcement, while `0.19.0+`
  still requires fresh tool-catalog characterization (`Unsupported` when
  `required: true`, `"unverified"` when `required: false`). Because ZCode does
  not expose built-in tool names at handshake, trusting that `0.18.x` patch
  releases keep the characterized 23-tool built-in catalog stable is an
  **explicit bounded residual risk across all patch-compatible `ToolList::Deny`
  sessions** (`toolCount` arrives only after the first turn starts, cannot
  detect 1-for-1 same-count tool replacement, and cannot by itself prove
  enforcement prior to first-turn observation). As a **secondary
  defense-in-depth check** for observed tool-count excess,
  `SessionPlan::tool_limit()` additionally enforces `toolCount <= remaining.len()`
  strictly when `uses_denylist && is_enforced && spec.mcp_servers.is_empty()`
  (gating on `is_enforced`—which requires `config_isolation`—so non-isolated
  optional-constraint sessions with user plugins or ambient MCP tools continue
  succeeding as `"unverified"` without false turn failures, while keeping the
  existing `ToolList::Allow` check intact). When `spec.mcp_servers` is
  non-empty, `toolCount` also includes unknown external MCP tool counts, so
  even this secondary count check is unavailable.
- **Write- and `read_roots`-constrained `/rewind` and `/fork` refusal**:
  `driver-zcode-app` refuses prompts and role instructions starting with
  `/rewind` or `/fork` (`DriverError::Unsupported`) whenever the session is
  read-only (`access == ReadOnly` or `write_scope == None`), carries a
  `write_scope` constraint (`write_scope == WorkspaceOnly`), or carries any
  non-empty `read_roots` constraint (`!plan.writes.read_roots.is_empty()`,
  preventing unapproved workspace restoration/deletion from bypassing standalone
  `read_roots` protection even when `access == workspace_write` and `write_scope`
  is omitted). Unconstrained `workspace_write` sessions (with no `write_scope`
  and empty `read_roots`) allow native `/rewind` and `/fork` commands.

#### 3. Capability-Aware `Option<bool>` Smart Default for `require_mcp_attach_verification` (Amends `ADR-002` Decision 5 and `ADR-005` Decision 9)

- `CreateSessionRequest.require_mcp_attach_verification` becomes `Option<bool>`
  on HTTP `POST /v2/sessions` and External Host MCP `dolgorae_session_start`
  (with CLI `session start` passing `None`).
- Both omitting the field and passing explicit JSON `null` deserialize to
  `None` and resolve to `driver.supports_caller_mcp_attach_verification()`:
  - `true` on `driver-codex-app` and `driver-claude-wire` (synchronous
    pre-turn verification required; `"evidence": "provider_reported"` or
    `"dolgorae_enforced"`).
  - `false` on `driver-agy-acp`, `driver-grok-acp`, and `driver-zcode-app`
    (launch-time forwarding with `effective_settings.mcp_servers.evidence =
    "unverified"`).
- Passing explicit `require_mcp_attach_verification: true` remains strictly
  fail-closed (`501 DRIVER_UNSUPPORTED`) on drivers where
  `supports_caller_mcp_attach_verification() == false`. Passing any non-boolean,
  non-`null` JSON value fails with `400 BAD_REQUEST`. Observed concrete attach
  failures and `!mcp_injection_supported()` remain fail-closed regardless of
  the flag.

#### 4. Full `SessionSnapshot.context_refs` Parity Across HTTP, CLI, and MCP (Amends `ADR-003` Decision 4 `D11` and `R3-17`) and Non-Secret Schema Diagnostics

- **MCP `SessionSnapshot` parity**: `dolgorae-mcp` removes post-serialization
  `context_refs` stripping (`snapshot_to_mcp_val` and
  `wait_response_to_mcp_val`) so External Host and Scoped Actor MCP tools return
  the exact same `SessionSnapshot` JSON shape (including `context_refs`) as
  HTTP `/v2/sessions*` and CLI `dolgorae session *`.
- **Scoped D11 and preserved D13 invariants (amending `ADR-003` D11 / R3-17)**:
  `dolgorae-core` and all five drivers still never inject `context_refs` or
  `AQUARIUM_CONTEXT` into Dolgorae-authored prompts, role instructions, digests,
  idempotency keys, or Dolgorae-initiated outbound provider API requests, and
  `dolgorae serve` / `dolgorae mcp` still never read `AQUARIUM_CONTEXT` from
  their own process environment (`ADR-003` D13, enforced statically by
  `check_mcp_aquarium_context_isolation`). Because Scoped Actor MCP tools
  (`actor_delegate`, `actor_child_status`, `actor_child_wait`,
  `actor_child_cancel`) are injected into provider CLIs and serialize
  `SessionSnapshot` into MCP `content[].text`, restoring 1:1 `context_refs`
  parity means inherited correlation references in Scoped Actor MCP tool results
  may be forwarded by the provider CLI to its model API; `ADR-003` D11 is
  explicitly narrowed to Dolgorae-authored inputs and direct provider requests
  accordingly (disclosed in `docs/specs/README.md`, `docs/protocol/mcp-v2.md`,
  and `skills/use-dolgorae/SKILL.md`).
- **Non-secret schema bounds diagnostics**: `dolgorae-core/src/schema.rs`
  includes observed Unicode scalar string lengths, array item counts, object
  property counts, exact finite numeric values formatted from the original
  `serde_json::Number` (preserving precision for integers beyond `2^53` rather
  than formatting `f64`), and `oneOf` match counts in `OUTPUT_SCHEMA_MISMATCH`
  validation error strings while never echoing raw string contents.

### Rejected Alternatives

1. **Add an opt-in `SessionConstraints.env_isolation` wire field to strip all
   foreign API keys and developer variables**: Rejected. Stripping unrelated
   provider env vars inside a same-user non-sandboxed or provider-sandboxed
   process is not a real security boundary (same-UID code can still read files
   unless OS-sandboxed) while adding permanent schema, OpenAPI, MCP, and
   5-driver conformance surface for a knob no current consumer (`Gul`,
   `Haeryong`, `Doksuri`, `Aquarium`) requests.
2. **Allow `DOLGORAE_ZCODE_BIN` to decrypt `enc:v2:os:` Keychain credentials
   behind a secondary `DOLGORAE_ZCODE_ALLOW_BIN_KEYCHAIN=1` opt-in variable**:
   Rejected. Any ambient environment opt-in weakens the signed-bundle Keychain
   boundary; legitimate custom signed bundles already use
   `DOLGORAE_ZCODE_APP_BUNDLE`, and offline test harnesses (`FakeInstall`) use
   plaintext test credentials in isolated `HOME` directories.
3. **Keep `require_mcp_attach_verification` rejecting explicit JSON `null` with
   `400 BAD_REQUEST`**: Rejected. `AnswerInteractionRequest.expected_session_revision`
   (`TASK-155`) already established Dolgorae's `Option<T>` convention where
   both field omission and explicit JSON `null` deserialize to `None` while
   wrong JSON types fail with `400 BAD_REQUEST`; typed OpenAPI/MCP clients
   routinely serialize unset optional fields as `null`.
4. **Fold deprecated capability boolean removal (`EPIC-033`) and
   `expected_session_revision` removal into `EPIC-042` (`v0.2.1`)**: Rejected.
   Active `Gul` source still reads the five Stage-1 `DriverCapabilities`
   booleans (removal gated on `EPIC-033` / Gul capability migration per
   `ADR-002` Decision 3) and still sends `expected_session_revision` (removal
   separately gated on released Gul stopping transmission of that field per
   `docs/specs/README.md` §7 and `docs/protocol/openapi-v2.yaml`); both must
   remain intact in `dolgorae v0.2.1`.

### Consequences

- `TASK-163` reclaims ~25 production lines in `dolgorae-driver-runtime`
  (`1,995 -> ~1,970 / 2,000`), retires the `CLAUDE_API_KEY` banned-term guard
  exemption, and stops breaking child workspace tests/builds that rely on
  unrelated API keys or `NODE_OPTIONS`.
- `TASK-164` eliminates redundant ~200 ms `codesign` spawns on warm
  `ZcodeAppDriver` sessions, closes the `DOLGORAE_ZCODE_BIN` Keychain leak
  vector, restores actionable redacted `stderr` and JSON-RPC error diagnostics,
  keeps ZCode constrained sessions working across `0.18.x` patch updates, and
  restores `/rewind` and `/fork` in unconstrained interactive sessions.
- `TASK-165` makes caller-supplied `mcp_servers` work out of the box across all
  five drivers with truthful `"evidence": "unverified"` reporting on async-MCP
  drivers, restores 1:1 `SessionSnapshot` parity across HTTP, CLI, and MCP, and
  improves `OUTPUT_SCHEMA_MISMATCH` diagnostics without exposing secret string
  payloads.
