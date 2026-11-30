# Architecture Decision Records

This directory records accepted architectural decisions, their rationale, and
rejected alternatives for Dolgorae v2.

## ADR-001: Dolgorae v2 Clean-Break Multi-Provider Actor Architecture

- **Status**: Accepted (Decisions 1, 3, and 5 amended by `ADR-002`)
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
- **Embedding `zcode` or proprietary harness runtimes**: Rejected. Dolgorae must remain provider-neutral and depend only on documented local CLI protocols.
- **Gul wrapper daemon**: Rejected. Making Gul own Dolgorae's daemon lifecycle would couple CLI, Aquarium, and MCP users to a desktop host and leak Gul concepts (`Carrier`, `ControllerKind`, `Profile`) into the core control layer.
- **Retaining gRPC / Buf / Go toolchain**: Rejected. Local UDS HTTP/1.1 JSON + SSE removes Buf/protoc/Go build dependencies, simplifies debugging and SSE replay (`Last-Event-ID`), and keeps the toolchain to Rust 1.97.1 + Python 3 stdlib.

### Consequences

- Build and validation require only Rust 1.97.1 (`rustfmt`, `clippy`) and Python 3 stdlib (`make test`).
- Driver isolation and line budgets are enforced mechanically in CI and local gates.
- Stage 1 delivers the complete v2 daemon, core engine, 3 Tier-1 drivers, and dual-mode MCP (`EPIC-025`, completed); Stage 2 migrates Gul (`EPIC-026`, completed); Stage 3 integrates Haeryong and Aquarium (`EPIC-032`).

## ADR-002: Driver Runtime Crate, Unified Driver Contract, Session Constraints, and Activity Status

- **Status**: Accepted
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
   `--include-default-customizations=false`, `--add-dir`) are appended only for
   sessions that request the corresponding isolation or `read_roots` options.
3. **Amends `ADR-001` Decision 5 (Dedicated Daemon Home and Socket)**:
   Dolgorae remains a standalone same-user local daemon (`dolgorae serve`) with
   a fixed default per-user home (`~/.dolgorae`) when omitted, and a consumer
   such as Haeryong may run a separate daemon instance by passing explicit
   `--home` (`DOLGORAE_HOME`) and `--socket` (`DOLGORAE_SOCKET`) paths (already
   accepted by `dolgorae-cli`). No consumer embeds Dolgorae in-process;
   isolation is achieved via a dedicated daemon instance. `TASK-107` aligns
   `docs/specs/README.md` §4, `docs/architecture/README.md` §4, and `AGENTS.md`
   to this rule.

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
   settings may pre-allow edits before ACP prompts, and OS-level confinement
   under `--sandbox` remains `unobserved` until evaluated in `TASK-114`). Where
   a bypass path remains possible on a provider, a `required: true` constraint
   fails creation and a `required: false` constraint proceeds with
   `"evidence": "unverified"`. Similarly, Agy cannot remove `search_web`, and
   `invoke_subagent` on Agy ran without a permission prompt in `TASK-105`.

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
  1,500-line budget.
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
    from physical production line budgets (`22,000` Core group and `1,500`
    `dolgorae-driver-runtime`), and enforces that no non-dev workspace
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
  - Agy exposes no tool-removal flag; both `search_web` and `invoke_subagent`
    executed without `session/request_permission`, while file edits and shell
    commands prompted (only for requests reaching ACP; without `--gemini-dir`
    isolation user permission settings may pre-allow edits, and `--sandbox`
    OS-level confinement remains `unobserved` until `TASK-114`).
  - Whenever a remaining native tool outside the requested surface, a possible
    prompt bypass (such as unisolated Agy user permission settings), or an
    unobserved provider boundary (such as whether Codex `functions.exec` itself
    can bypass provider-side tool or sandbox constraints beyond calling
    caller-declared MCP tools, to be verified in `TASK-127`; Agy's unprompted
    `invoke_subagent`; or Agy `--sandbox` until `TASK-114`) prevents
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
    - Claude uses `--setting-sources ""` with `--strict-mcp-config` (removing
      hooks, `CLAUDE.md`, plugins, and skills while keeping OAuth; separate
      auto-memory and hosted connector behavior under `--setting-sources ""`
      remains `unobserved` and is verified when wired in `TASK-134`).
    - Agy uses `--gemini-dir` with `--include-default-customizations=false`
      (removing `~/.gemini` rules, skills, and plugins while keeping Google
      OAuth; separate hooks, connectors, or memory outside `--gemini-dir`
      remain `unobserved` and are verified when wired in `TASK-133`).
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
  prevents ambient user-configured MCP servers from bypassing approval policies
  while letting unattended callers invoke their declared tools and mailbox
  endpoints without interactive round trips. Claude enforces it provider-side
  via `--allowedTools`; Codex and Agy enforce it driver-side by answering
  matching approval requests without emitting a user interaction. `write_scope`,
  `network_access`, and `tool_surface` evaluate the provider's built-in tools
  and sandbox boundaries, so attaching a caller-declared MCP server does not
  downgrade those effective settings to `"evidence": "unverified"` or fail
  `required: true`. Because `TASK-105` verified across all three providers that
  caller-supplied MCP servers execute outside the provider sandbox, `mcp_servers`
  carries separate factual metadata noting that external MCP servers run
  outside the provider sandbox, and `allow` makes no claim of provider sandbox
  enforcement over external MCP server side effects.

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
