# Dolgorae v2 Architecture

This document owns the workspace topology, crate dependency boundaries, line
budgets, state ownership, and explicit non-goals of Dolgorae v2.

## 1. Eleven-Crate Cargo Workspace

Dolgorae v2 is organized as a Rust 2024 workspace (`rust-version = "1.97.1"`,
`resolver = "3"`) with workspace-wide `unsafe_code = "deny"` and
`clippy::all = "deny"`:

```text
crates/
  dolgorae-spi/               Pure driver-only SPI traits, events, and tolerant serde types
  dolgorae-core/              Roles, unified Session/Actor/Mailbox engine, SQLite event log, artifacts
  dolgorae-api/               UDS HTTP/1.1 JSON + SSE server (Axum/Hyper) and peer-cred auth
  dolgorae-mcp/               Stdio MCP adapter (External Host Mode + Scoped Actor Mode)
  dolgorae-cli/               Binary `dolgorae` — sole composition root wiring drivers into core/API/MCP
  drivers/
    dolgorae-driver-runtime/  Shared provider-neutral driver runtime (framing, RPC correlation, PGID supervision/reaper, binary probing, child env hygiene; omits `driver-` prefix)
    driver-codex-app/         Tier-1 structured driver for `codex app-server --stdio`
    driver-claude-wire/       Tier-1 structured driver for `claude -p --verbose ... stream-json`
    driver-agy-acp/           Tier-1 structured driver for `agy acp --stdio --process-per-session`
    driver-grok-acp/          Tier-1 structured driver for `grok agent --no-leader stdio`
    driver-zcode-app/         Tier-1 structured driver for `zcode.cjs app-server --stdio` (`ADR-005`)
```

## 2. Mechanical Dependency Rules

Enforced mechanically on every gate run by `tools/check_v2_guards.py` over the
full transitive closure of `cargo metadata --no-deps --format-version 1 --offline`
across all dependency kinds (`normal`, `dev`, and `build`):

1. **`dolgorae-spi`**:
   - Zero workspace sibling dependencies.
   - Zero forbidden heavy dependencies (`rusqlite`, `axum`, `hyper`, `clap`, `tonic`, `prost`).
   - Owns only driver traits, specs, capabilities, interaction types, normalized events, and `DriverError`. Must never contain cursors, revisions, SSE framing, HTTP 409 conflicts, or 256 KiB/64 MiB payload bounds.
2. **Core / API / MCP isolation**:
   - `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, and `dolgorae-mcp` MUST NOT reach any `driver-*` crate or `dolgorae-driver-runtime` transitively across `normal`, `dev`, and `build` dependencies.
   - Non-test source (excluding `#[cfg(test)]`; `#[cfg(feature = "test-support")]` modules remain scanned) in `spi`/`core`/`api`/`mcp` MUST NOT leak provider-specific wire vocabulary or legacy v0.1/consumer vocabulary (`codex`, `claude`, `agy`, `grok`, `acp`, `app-server`, `thread/`, `session/prompt`, `Carrier`, `ControllerKind`, `zcode`, `herdr_core`, `libproc`).
3. **Shared driver runtime (`dolgorae-driver-runtime`)**:
   - Intentionally omits the `driver-` prefix so `driver-*` remains reserved for provider adapters.
   - May depend within the workspace ONLY on `dolgorae-spi` (never on any `driver-*`, `dolgorae-core`, `dolgorae-api`, `dolgorae-mcp`, or `dolgorae-cli`).
   - Subject to `SPI_FORBIDDEN_EXTERNAL_DEPS` (`rusqlite`, `axum`, `hyper`, `clap`, `tonic`, `prost`).
   - Non-test source (excluding `#[cfg(test)]`; `#[cfg(feature = "test-support")]` modules remain scanned) is scanned by `BANNED_TERM_PATTERNS`. Prior to `TASK-163` (`EPIC-042`), `dolgorae-driver-runtime` exempted the exact case-sensitive token `CLAUDE_API_KEY` for the shared API-key denylist; `TASK-163` (*Implementing Task: `TASK-163` / `EPIC-042`*, `ADR-006` Decision 1) moves provider API-key denylists into each owning `driver-*` crate and retires that `CLAUDE_API_KEY` guard exemption while keeping `dolgorae-driver-runtime` strictly below `2,000` production lines.
4. **Driver isolation**:
   - Each `driver-*` crate may depend within the workspace ONLY on `dolgorae-spi` and `dolgorae-driver-runtime` (never `core`, `api`, `mcp`, `cli`, or another `driver-*` crate). A `driver-*` crate may also name itself as a `dev` dependency, so that its integration tests can enable its own `test-support` feature; a `normal` or `build` self-dependency fails the guard.
   - Each driver owns its native request ID mapping and native permission grant mapping privately, exposing only opaque `String` IDs across `dolgorae-spi`.
5. **Single composition root**:
   - `dolgorae-cli` is the ONLY crate permitted to depend on `driver-*` crates alongside `core`, `api`, and `mcp`.
6. **`test-support` feature containment and static source-hygiene guards**:
   - No non-dev (`normal` or `build`) workspace dependency may enable the `test-support` feature (and no workspace crate may activate `test-support` via `default` or any non-`test-support` feature), so test harnesses and fakes (`dolgorae-spi` `test-support` shared `FakeDriver`/`FaultStub` per `ADR-002` and `TASK-158`, `dolgorae-driver-runtime` `test-support` shared conformance suite per `TASK-111`, `driver-grok-acp` `test-support` resume-retry backoff override per `TASK-159`, and `driver-zcode-app` `test-support` unsigned-bundle test switch per `TASK-149` plus close-limit override per `TASK-159`) are never compiled into production binaries.
   - Crate-scoped ambient-environment isolation (`dolgorae-core` never calling ambient `HOME` resolvers `env::home_dir`, `use ... home_dir`, bare `home_dir(` calls, `var("HOME")`, `var_os("HOME")`, or `dirs::`, keeping `CoreConfig.home_dir` as the sole authority; `dolgorae-mcp` never reading ambient `AQUARIUM_CONTEXT` per `ADR-003` D13), the `#[ignore]` `make test-deploy` prefix and layer-isolation guard (`deploy_*` across `test-deploy-unit`, `test-deploy-int`, and `test-deploy-e2e`, with external-network/LLM `deploy_live_*` tests restricted exclusively to `test-deploy-e2e` so `unit` and `int` remain strictly network-free), layer-level 1:1 `cargo metadata` target partitioning in `Makefile`, and `/config.template.yaml` repository hygiene are enforced statically in `tools/check_v2_guards.py` (`TASK-157`) rather than via prose or substring matching inside Rust tests.

## 3. Production Line Budgets

Enforced mechanically by `tools/check_v2_guards.py` (`ADR-002` Amendments 1 and 4, `ADR-005`):

| Scope | Budget (physical production lines) |
| --- | --- |
| `dolgorae-spi + dolgorae-core + dolgorae-api + dolgorae-mcp + dolgorae-cli` | `<= 22,000` lines |
| `dolgorae-driver-runtime` | `<= 2,000` lines |
| Each individual `driver-*` crate | `<= 5,000` lines |

Counting rules:
- Scans `src/**/*.rs`, `build.rs`, `examples/**/*.rs`, and `benches/**/*.rs` for each workspace crate.
- Excludes crate `tests/` directories (integration tests), brace-matched `#[cfg(test)]` items, and brace-matched `#[cfg(feature = "test-support")]` (including `#[cfg(all(..., feature = "test-support", ...))]`) items and `#![cfg(feature = "test-support")]` module files from physical production line counts. Banned-term scanning excludes only `#[cfg(test)]` items, so `#[cfg(feature = "test-support")]` code remains subject to `BANNED_TERM_PATTERNS`.
- **Anti-evasion rule**: Any regular production item placed after a `#[cfg(test)] mod` block in the same source file fails the guard immediately. All unit test modules must appear at the end of their source file; dedicated `#[cfg(feature = "test-support")]` modules are excluded from production line counts without triggering the trailing `#[cfg(test)] mod` rule.

## 4. State Ownership and Process Topology

```text
External Client (CLI / Gul / Haeryong / Aquarium / Host MCP)
   │  UDS HTTP/1.1 JSON + SSE (`<socket>`, default `~/.dolgorae/run/dolgorae.sock`, LOCAL_PEERCRED)
   ▼
dolgorae serve (standalone same-user daemon; default `~/.dolgorae` or explicit `--home`/`--socket`)
   ├── dolgorae-api  (peer_cred auth, HTTP/1.1 routes, SSE replay & heartbeat)
   ├── dolgorae-core (SQLite WAL state/event/mailbox DB, 256KiB/64MiB artifact store, Role loader)
   └── Driver Supervisors (one child process per active driver session)
         ├── driver-codex-app   ──stdio──▶ codex app-server --stdio
         ├── driver-claude-wire ──stdio──▶ claude -p --verbose ... stream-json
         ├── driver-agy-acp     ──stdio──▶ agy acp --stdio --process-per-session
         ├── driver-grok-acp    ──stdio──▶ grok agent --no-leader stdio
         └── driver-zcode-app   ──stdio──▶ ZCode zcode.cjs app-server --stdio
                │
                └── (optional Scoped MCP) ──stdio──▶ dolgorae mcp --scoped [--mailbox-profile full|self-only]
                                                        │ (DOLGORAE_ACTOR_TOKEN over UDS)
                                                        ▼
                                                  dolgorae serve
```

- The default per-user home is fixed at `~/.dolgorae`. A consumer that needs an isolated lifecycle or state (such as Haeryong) may run a separate same-user daemon instance by passing explicit `--home` (`DOLGORAE_HOME`) and `--socket` (`DOLGORAE_SOCKET`) paths (`ADR-002` Amendment 3).
- SQLite (`rusqlite` bundled, WAL mode) under `<home>/state.db` (default `~/.dolgorae/state.db`) is the single durable authority for sessions, actors, revisions, event logs, pending interactions, mailbox messages, persisted `exit_proof` snapshots on closed/failed sessions until purge, artifact metadata and per-session `session_artifacts` ownership links, and indexed session correlation references (`session_context_refs`, `ADR-003`).
- **Provider process environment (`ADR-003`)**: On every provider subprocess spawn (session start, session resume, and session-less version probes), each driver strips inherited `AQUARIUM_CONTEXT` and `DOLGORAE_ACTOR_TOKEN`, never adds any `DOLGORAE_*` variable, and sets `AQUARIUM_CONTEXT` only from the session specification composed by `dolgorae-core` (following Gul repository `irootkernel/gul`, `docs/aquarium-interfaces/README.md`, "Aquarium interface set v1" rev `1.0.0`, commit `a53dd0f35e14e687559f7a7f0cc8e32e719ea712`). Every `McpServerInjection` that Dolgorae builds (including caller-supplied MCP entries) also receives the composed `AQUARIUM_CONTEXT` in its `env`, overwriting any caller-supplied `AQUARIUM_CONTEXT` key, while `dolgorae serve` and `dolgorae mcp` never read `AQUARIUM_CONTEXT` from their own environment.
- Artifact blobs live under `<home>/artifacts/<sha256[0..2]>/<sha256>` (default `~/.dolgorae/artifacts/<sha256[0..2]>/<sha256>`). Purging a closed or failed session deletes its SQLite rows (including `session_artifacts` links) in one transaction and deletes orphaned unshared blobs under the daemon artifact GC write lock after commit while preserving blobs still referenced by any other session.
- **ZCode credential handling (`ADR-005`, amended by `ADR-006`)**: ZCode's app-server asks its host for the Coding Plan key, so `driver-zcode-app` is the only component that holds a provider credential. It reads ZCode's own files read-only, decrypts `enc:v2:os:` values through the signed ZCode bundle executable over private pipes (*Implementing Task: `TASK-164` / `EPIC-042`*: caching verified content-hashed bundle fingerprints in memory across spawns with live content-digest revalidation and refusing `enc:v2:os:` Keychain decryption inside `read_key()` on every resolution whenever `DOLGORAE_ZCODE_BIN` overrides the bundle launcher), and keeps the key in session memory only. The key never reaches `dolgorae-core`, SQLite, artifacts, events, or Dolgorae's logs. ZCode Desktop stays the owner of the login. Prior to `TASK-164`, the driver discarded app-server and helper `stderr`; from `TASK-164` (*Implementing Task: `TASK-164` / `EPIC-042`*, `ADR-006` Decision 2), helper failures remain strictly fixed-text allowlisted (never forwarding raw helper `stderr` or `stdout`), while app-server `stderr` captures bounded tails scrubbed (`"<redacted>"`) against all session secrets (active/dropped `PlanKey` values in `KeyHolder`, `DOLGORAE_ACTOR_TOKEN`, and caller `mcp_servers[*].env` values including multi-line components and JSON-escaped forms, discarding `> 64 KiB` lines or unredacted-risk text whole) so crashes surface non-secret diagnostics. Its `test-support` feature contains the only way to skip the bundle's signature check; normal builds do not include it.
- No gRPC (`tonic`/`prost`/`buf`), no `unsafe` Rust (`tokio::net::UnixStream::peer_cred()` handles macOS `LOCAL_PEERCRED` safely), and no `libproc` FFI.

## 5. Responsibility Transfer and Explicit Non-Goals

| Concern | Owner | Explicit Non-Goal in Dolgorae v2 |
| --- | --- | --- |
| Conversation history & LLM turns | Provider CLIs (`codex`, `claude`, `agy`, `grok`, `zcode`) | Dolgorae does not re-implement LLM clients or raw HTTP provider APIs |
| Multi-provider actor sessions, delegation, mailbox, approvals, artifacts | **Dolgorae v2** | No PTY scraping or screen-buffer parsing (Tier-1 structured protocols only) |
| Desktop UI, mobile push, terminal tabs, user profile/carrier vocabulary | Consumers (e.g., Gul) | Gul vocabulary (`ControllerKind`, `Carrier`, `Profile`) never enters Dolgorae v2 API/SPI |
| Cross-tool observation aggregation & correlation graphs | Gul cockpit (`irootkernel/gul`, `Aquarium interface set v1` @ `a53dd0f`) | Dolgorae does not aggregate, proxy, or relay another Aquarium tool's observations or resolve foreign `aq:*` references |
| Workflow state machines, git commits, release gates | Aquarium / Podway | Dolgorae does not embed Podway procedures or Aquarium workflow policy |
| Legacy v0.1.4 Codex gRPC protocol | `legacy/v0.1.4` branch | No v0.1.4 protobuf or migration compatibility shim in v2 |
