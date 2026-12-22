# Test Pyramid Optimization and Testability Hardening

- **Status**: Active `Detailed SOT` Work Dossier (Consumer Epic: `EPIC-041`)
- **Date**: 2026-12-22
- **Target Repository**: `irootkernel/dolgorae`
- **Canonical Roadmap Authority**: [docs/roadmap/README.md](../roadmap/README.md) (`docs/roadmap/README.md` remains the sole owner of epic/task identity, ordering, dependencies, lifecycle vocabulary, and delivery status)
- **Audited Baseline**: Post-`EPIC-040` / `TASK-156` (`HEAD 8e8edd8`, `SQLite SCHEMA_VERSION = 8`, 11-crate Rust 2024 workspace)
  - **Roadmap High-Water Marks**: `EPIC-040`, `TASK-156` (Adopted IDs: **`EPIC-041`**, **`TASK-157`..`TASK-162`**)
  - **ADR High-Water Mark**: `ADR-005`
  - **Verified Production Line Counts (`python3 tools/check_v2_guards.py`)**:
    - Core group (`dolgorae-spi: 2,463` + `dolgorae-core: 12,920` + `dolgorae-api: 1,939` + `dolgorae-mcp: 1,524` + `dolgorae-cli: 1,864`): **`20,710 / 22,000`** (`1,290` lines headroom)
    - `dolgorae-driver-runtime`: **`1,998 / 2,000`** (**CRITICAL: only `2` lines of production headroom**)
    - Per-driver budget (`<= 5,000` per `ADR-005`): `driver-codex-app: 2,012`, `driver-claude-wire: 2,200`, `driver-agy-acp: 2,197`, `driver-grok-acp: 2,200`, `driver-zcode-app: 4,126`
- **Compatibility Classification**: **100% Public-Contract-Preserving Internal Hardening** (zero changes to CLI grammar, terminal ANSI styling, or exit codes `0`/`1`/`2`, UDS HTTP/1.1 22-path / 27-operation OpenAPI contract, stdio MCP 19 External Host + 7 Scoped Actor / 2 `self-only` tools, live daemon runtime behavior, SQLite `SCHEMA_VERSION = 8`, default `~/.dolgorae` home, or deprecated `DriverCapabilities` booleans owned by `EPIC-033`)

## 1. Current Test Suite and Testability Diagnostic Summary

### 1.1 Baseline Inventory, Layer Miswiring, and Pre-Implementation Reference Measurements

Auditing all 11 workspace crates and repository tooling at `HEAD 8e8edd8` identifies **`484` Rust tests** across **`48` Cargo test binaries** (`174` `[lib]` unit tests across `10` `[lib]` binaries—including `14` `dolgorae-driver-runtime` conformance negative-control unit tests activated under `--workspace` via driver `dev-dependencies` feature unification, though skipped under standalone `-p dolgorae-driver-runtime --lib`—plus `2` `[[bin]]` unit tests in `1` `[[bin]]` binary `crates/dolgorae-cli/src/main.rs`, and `308` `tests/*.rs` integration/E2E tests across `37` `[[test]]` binaries, including `29` `#[ignore]` external provider CLI / LLM tests) and **`4` Python unittest methods** in `tools/test_check_v2_guards.py`.

1. **`Makefile` cross-layer duplication, empty `test-e2e`, and missing `test-deploy` tier**:
   - `make test-unit` runs `cargo test --workspace --lib` (`174` unit tests) plus `tools/test_*.py`.
   - `make test-int` runs `cargo test --workspace --tests`. In Cargo, `--tests` selects **all testable targets** (`[lib]`, `[[bin]]`, and `tests/*.rs`), re-running all `174` `--lib` unit tests a second time, running `dolgorae-cli`'s full-binary subprocess E2E suites (`cli_e2e` and `activity_status_parity`) inside `test-int`, and compiling/invoking the `live_*_constraints` external provider CLI / LLM binaries inside `test-int`.
   - `make test-e2e` runs `cargo test --workspace --bins`, executing **zero** E2E tests and re-running the `2` `dolgorae-cli/src/main.rs` unit tests a second time.
   - No `test-deploy` tier exists today, forcing `64 MiB+` disk/UDS streaming saturation tests, sabotaged-subprocess negative-control matrices, and 35-turn 5-driver cross-product E2E sweeps to run on every routine development iteration alongside fast functional checks, while leaving the `29` real external provider CLI / LLM tests scattered across driver `tests/*.rs` files behind silent early returns instead of wiring them cleanly under `test-deploy-e2e`.
2. **`.gaori/tester.yaml` drift**:
   - Hardcodes `PYTHON_BIN=.venv/bin/python` in `commands.full` and `commands.e2e` (while omitting it in `commands.unit`), violating `AGENTS.md`'s stdlib-only `python3` toolchain requirement on clean environments without `.venv` (matching `.github/workflows/ci.yml`, which provisions stdlib Python 3.13 without `.venv`).
   - Omits `prepare` (`make test-prepare`), `e2e-system` (`make test-e2e-system`), and `deploy` (`make test-deploy` and its `deploy-unit` / `deploy-integration` / `deploy-e2e` / `deploy-e2e-system` sub-stages).
3. **Passive Pre-Implementation Reference Observations (`HEAD 8e8edd8`, macOS, 47 pre-built `[lib]`/`[[test]]` binaries excluding the 2-test `dolgorae` `[[bin]]` binary; never used as pass/fail gates)**:
   - Sequential execution of those `47` test binaries immediately after a fresh build: **`164 s`**; warm second execution: **`~78 s`** (`~2 s` per binary first-run macOS executable scan overhead, incurred even on 0-test `live_*` binaries).
   - Largest single contributors on warm runs: `activity_status_parity` (`14.9 s`), `driver-zcode-app` `session_protocol` (`7.9 s`), the 8 redundant Stage-1 / `*_runtime_env` driver binaries combined (`~9 s` test body + `8 × ~2 s` cold binary scan), `cli_e2e` 13 tests (`2.2 s`), and `api_integration` (`0.9 s`).
   - Splitting Cargo invocations with `-p <subset>` alters workspace feature unification and triggers `7–9` crate recompilations (`~7.0–8.8 s` per feature-divergent stage), whereas keeping `--workspace` across every stage triggers **`0` recompilations** (`~0.1 s` target dispatch after `cargo test --workspace --no-run`).

### 1.2 Structural Repeated-Work and Testability Bottlenecks

1. **Three-way driver test binary overlap (`8` redundant binaries)**:
   - `driver-codex-app`, `driver-claude-wire`, and `driver-agy-acp` maintain Stage-1 integration binaries (`codex_driver_integration.rs`, `fake_stdio.rs`, `acp_conformance.rs`), runtime-port binaries (`*_runtime_env.rs`, also present on `grok-acp` and `zcode-app`), and the shared 18-scenario `conformance.rs` suite—linking `8` redundant Cargo `[[test]]` binaries (`37 -> 29` `tests/*.rs` targets and `48 -> 40` total test binaries once retired) and repeating identical probe, env-scrubbing, streaming, approval, interrupt, EOF-ordering, and `PGID` teardown scenarios three times.
2. **Repeated Python interpreter spawns for fake installation bundle generation and subtest binary re-execution**:
   - `python3 crates/drivers/driver-zcode-app/tests/make_fake_install.py` spawns a fresh Python 3 interpreter `23+` times inside `driver-zcode-app` integration tests (`FakeInstall::new()`) plus additional times in `cli_e2e.rs` and `activity_status_parity.rs` just to write 5 tiny text files (`ZCode` wrapper, `zcode.cjs`, `zcode-builtin.json`, `setting.json`, `credentials.json`).
   - `run_seeded_env_subtest` (`crates/drivers/dolgorae-driver-runtime/src/conformance/mod.rs:321`) re-executes the outer Cargo test binary as a child process to seed environment variables instead of passing isolated child environments or per-instance driver overrides directly.
3. **Duplicated ad-hoc mock drivers across core, API, and MCP**:
   - Although `ADR-002` Decision 2 designated `dolgorae-spi` (`feature = "test-support"`) as the single home for the shared mock driver, `dolgorae-spi/Cargo.toml` defines no `test-support` feature yet; `core_engine_tests.rs`, `api_integration.rs`, and `mcp_integration.rs` each maintain separate bespoke `MockDriver` implementations plus inline one-off driver structs.
4. **Subprocess-only CLI entry and private API router**:
   - `crates/dolgorae-cli/src/main.rs` (`457` lines, with `mod commands;`) reads `std::env` directly and terminates via `Cli::parse()` / `std::process::exit(1)`, forcing pure flag-pairing, `AQUARIUM_CONTEXT` 9-branch merge/diagnostics, and `--json` vs. human output formatting tests to spawn full `dolgorae` + `dolgorae serve` subprocesses in `cli_e2e.rs`.
   - `crates/dolgorae-api/src/server.rs` keeps `build_router` private, preventing fast in-process `tower::ServiceExt::oneshot` route-registration verification against `docs/protocol/openapi-v2.yaml`.

### 1.3 Sporadic (Flaky) Hazards and Post-Failure Diagnostic Blind Spots

1. **Undrained daemon `stderr` pipe deadlock and lost failure logs**:
   - `crates/dolgorae-cli/tests/cli_e2e.rs` (`L190+`) and `crates/dolgorae-cli/tests/activity_status_parity.rs` spawn `dolgorae serve` with `.stderr(Stdio::piped())` wrapped in `ChildGuard` without reading `child.stderr`. Under elevated `RUST_LOG` or repeated `tracing::warn!` diagnostics, filling the OS pipe buffer (~64 KiB) blocks the daemon on stderr writes, and panicking tests discard all daemon stderr output.
2. **Socket-existence polling instead of HTTP readiness**:
   - Most `cli_e2e.rs` daemon startups poll `while !sock.exists()` (`L275`, `L593`, `L716`, `L1651`, etc.) rather than waiting for `/v2/health` to answer over UDS, leaving a brief window between filesystem inode creation and `accept()` readiness.
3. **Unconditional `TempDir` deletion on test failure**:
   - Every local `TempDir` / `TempDirGuard` / `FakeInstall` `Drop` implementation unconditionally calls `fs::remove_dir_all(&self.path)` even when `std::thread::panicking()` is `true`, destroying `<home>/state.db`, daemon stderr logs, and fake provider `*.jsonl` wire recordings immediately upon assertion failure.
4. **Fixed `sleep` waits before single-shot assertions**:
   - `crates/dolgorae-api/tests/api_integration.rs:718` (`sleep(40ms)` before `GET /interactions`), `crates/dolgorae-mcp/tests/mcp_integration.rs:416` (`sleep(80ms)` before `dolgorae_timeline_read`), and `crates/dolgorae-core/tests/core_engine_tests.rs` (`11` fixed `10..60ms` sleeps) rely on wall-clock sleeps before asserting asynchronous background drain state instead of awaiting deterministic cursor/revision conditions.

### 1.4 Fragile Prose, Source-Text, and Indentation Matching Tests (4 Total)

1. `crates/dolgorae-core/src/lib.rs:156` (`core_src_never_reads_home_env_or_dirs`): reads only top-level `crates/dolgorae-core/src/*.rs` (completely missing `src/store/*.rs`), splits crudely on `"#[cfg(test)]"`, and checks `!prod_only.contains("var(\"HOME\")")`, `"var_os(\"HOME\")"`, and `"dirs::"`. Fails on benign comments and misses subdirectories.
2. `crates/dolgorae-mcp/tests/mcp_integration.rs:1064-1076` (inside `mcp_context_refs_input_and_r3_17_strict_d11_omission`): reads `crates/dolgorae-mcp/src/*.rs` inside an async integration test and asserts `!prod.contains("AQUARIUM_CONTEXT")`.
3. `crates/dolgorae-cli/tests/cli_e2e.rs:2931-2943` (inside `task156_cli_session_turn_result_and_config_template`): reads `config.template.yaml` and `.gitignore` as raw text inside a CLI subprocess E2E test and checks literal sample placeholder substring `tpl.contains("isolation_dir: /path/to/_scratch/dolgorae")`.
4. `crates/dolgorae-api/tests/api_integration.rs:4494-4569` (inside `task156_http_turn_result_and_openapi_contract`): parses `docs/protocol/openapi-v2.yaml` by counting leading ASCII spaces (`line.starts_with("  /v2/")`, `line == "    get:"`, `line.starts_with("    ") && !line.starts_with("     ")`) without a YAML parser and without checking the actual Axum `Router`.

### 1.5 Mandatory Policy: Zero Quantitative Timing Assertions or Gates

- **Strictly forbidden**: `p95`/`p50` latency targets, hard wall-clock time-limit assertions (for example, "must finish under N seconds"), or percentage speedup gates (`X%` reduction) MUST NEVER be added as test assertions, `Makefile`/`gaori` failure thresholds, or Task acceptance gates. Bounded safety timeouts on async operations (for example, `5 s` or `120 s` deadlock prevention timeouts) remain safety guards, never benchmark pass/fail targets.
- **Passive observation only**: Total wall-clock runtime before (§1.1) and after `EPIC-041` may be recorded in Task closeout notes strictly as passive reference observations. All optimization acceptance criteria are structural (`0` `Compiling` lines across stages after `cargo test --workspace --no-run`, zero duplicate target runs across `make test` and `make test-deploy`, single `make_fake_install.py` Python spawn per binary via in-memory `OnceLock` template, `8` retired redundant driver binaries [`48 -> 40`], zero fixed-sleep-then-single-shot-assert patterns).

## 2. Settled Architectural Decisions and Production Seam Scope

### 2.1 Master-Approved Decision Summary

All architectural choices were reviewed, cross-checked against two rounds of independent review (`feedback.md`), and locked by Master on 2026-12-22:

| Decision | Selected Option | Rejected Alternatives & Rationale |
| --- | --- | --- |
| **D1. Production Testability Seams** | **1B-Refined (Narrow Zero-Behavior-Change Seams)**: `dolgorae-cli` async in-process `run_cli_with_io` + `CliEnv` (preserving exit codes `0`/`1`/`2` and terminal ANSI rendering inside existing `dolgorae` `[[bin]]` target without adding a new test binary), `dolgorae-api::build_app_router`, and targeted `#[cfg(feature = "test-support")]` timing builders (following `ZcodeAppDriver::with_answer_limit`) only on Grok resume retry and ZCode `CLOSE_LIMIT`. | **Binary-fingerprint `probe()` cache** is **excluded**: alters live daemon runtime behavior, misses fixed-`mtime` updates/wrappers, and conflicts with `specs/README.md` §13.2 per-probe `codesign` verification (`ZcodeAppDriver` already caches `version_cache` by `sha256` for `start_session`). **1C (`CoreEngine` traits)** adds unneeded trait boilerplate. |
| **D2. Legacy & Duplicate Test Cleanup** | **2A (Aggressive Consolidation + 1:1 Traceability)**: Retire `8` redundant Stage-1 and `*_runtime_env.rs` driver binaries (`48 -> 40` total test binaries) into `conformance.rs` + `<driver>_constraints.rs` + `live_<driver>_constraints.rs`; move CLI flag/env/formatting matrices to in-process `dolgorae-cli` `#[cfg(test)]` tests without adding a new Cargo binary. | **2B (Keep legacy test files)** retains `8` redundant Cargo `[[test]]` link and macOS scan targets. **Adding a separate `cli_integration` binary** adds unnecessary link/scan overhead when `dolgorae-cli`'s existing `[[bin]]` target already exercises `run_cli_with_io`. |
| **D3. `Store` Layer Boundary & Shared Fake** | **3A (`ADR-002` Alignment)**: Keep `Store` trait-free (`test-unit` = pure logic & in-process CLI/domain checks; `test-int` = local temp SQLite WAL `0600` + `ArtifactStore` + `CoreEngine` + fake-stdio drivers), and implement shared stateful `FakeDriver` + `FaultStub` in `dolgorae-spi` (`feature = "test-support"`). | **3B (`:memory:` SQLite dual-path)** misses `WAL`, `0600` permissions, and blob linkage, duplicating `Store` maintenance. **3C (`Store` repository traits)** contradicts `ADR-002` Rejected Alternative #3 and consumes Core line budget. |
| **D4. Prose / Source String-Match Removal** | **4A (Static Guards + Structured AST & Router Probe)**: Move crate-scoped forbidden env-symbol checks (grouped-import-safe `env::home_dir` / `home_dir(` / `var("HOME")` / `var_os("HOME")` / `dirs::` in `core`, `AQUARIUM_CONTEXT` in `mcp`) and repo config hygiene into `tools/check_v2_guards.py` (`test-prepare`) + behavioral tests; parse `openapi-v2.yaml` via `serde_yaml_ng` and verify all 22 paths / 27 ops via `build_app_router` `oneshot`. | **Blanket `home_dir` identifier ban** falsely rejects `CoreConfig.home_dir` and `home_dir: &Path`. **4B (Runtime-only)** misses unexecuted paths. **4C (Bare deletion)** drops OpenAPI `$ref`/route drift and static `D13` defense. |
| **D5. `Makefile`, `gaori`, & Failure Artifacts** | **5A (Unified `--workspace` Zero-Overlap Gate + Short `/tmp` Failure Retention)**: Use `cargo test --workspace` across all stages (`0` cross-stage recompilations after `--no-run` build), include all `8` `dolgorae-core` integration targets, remove `.venv/bin/python` from `.gaori/tester.yaml`, drain daemon `stderr` to disk, and root Unix `TestTempDir` directly under `/tmp` (`< 104`-byte macOS `AF_UNIX` `SUN_LEN`), retaining dirs only on panic or `DOLGORAE_TEST_KEEP_ARTIFACTS=1`. | **`-p` subset stage splits** diverge Cargo's feature graph and recompile 7–9 crates between stages. **`std::env::temp_dir()/dolgorae-test/...` on macOS** exceeds `104` bytes and fails UDS `bind()` (`AF_UNIX path too long`). |
| **D6. Two-Axis Taxonomy (Layer vs. Weight; Zero `offline/online` Split)** | **Two Orthogonal Axes**: **`unit` (`test-unit`, `test-deploy-unit`) and `int` (`test-int`, `test-deploy-int`) MUST NEVER use the network or communicate with external services/LLMs.** **`e2e` (`test-e2e`, `test-deploy-e2e`)** MAY connect to real test databases/daemons, use the network, or invoke external LLMs: essential lightweight E2E runs in `test-e2e`, while heavy multi-driver matrices and the `29` real external provider CLI / LLM E2E tests run in `test-deploy-e2e` (requiring `DOLGORAE_LIVE_SMOKE=1` with fail-closed panic if unset). `test-offline` and separate `test-live` targets do not exist. | **Splitting tiers by `offline` vs. `online` (`test-offline` / `test-live`)** conflates test layer responsibility with execution cadence/weight and misclassifies external-LLM driver checks as `int` rather than `e2e`. **Dropping `DOLGORAE_LIVE_SMOKE` completely** risks accidental live-account LLM calls on bare `cargo test -- --ignored`. |
| **D7. `make test` & `make test-deploy` Sequential Ordering & Exclusive Delta** | **Exclusive Delta Execution + `test-e2e-system`**: `make test` runs `test-prepare -> test-unit -> test-int -> test-e2e` (`test-e2e-system`) sequentially. `make test-deploy` runs **exclusively** `test-deploy-unit -> test-deploy-int -> test-deploy-e2e` (`test-deploy-e2e-system`) sequentially at Epic/Initiative closeout and Version Release QA with **zero overlap** against `make test` (omitting `test-e2e-ui` because Dolgorae has no UI). | **Re-running `make test` inside `test-deploy`** duplicates the entire routine suite when called after a passing `make test` gate. |

### 2.2 Detailed Production Seam Specification (Option 1B-Refined)

Every production change below MUST preserve 100% of external CLI flags, stdout/stderr semantics, terminal ANSI rendering, exit codes (`0`, `1`, `2`), HTTP wire schemas, MCP tool definitions, SQLite `SCHEMA_VERSION = 8`, live daemon runtime behavior, and security checks, while keeping **`dolgorae-driver-runtime <= 2,000` (`<= 1,998` target, `+0` net prod lines)**, **Core Group `<= 22,000`** (currently `20,710`, budget `+120` prod lines max), and **each `driver-* <= 5,000`**.

1. **`dolgorae-cli` Async In-Process Entrypoint and Environment/IO Seam (`crates/dolgorae-cli/src/{main.rs,commands.rs}`)**:
   - Keep `dolgorae-cli` as its single existing `[[bin]]` crate (`src/main.rs` + `src/commands.rs`, **without** adding a separate `src/lib.rs` `[lib]` target or `tests/cli_integration.rs` `[[test]]` binary) so **zero** new Cargo test binaries are created.
   - Introduce an explicit environment lookup, output writer, and async exit-code-preserving entrypoint:
     - `CliEnv`: wraps either live `std::env` (default in `main.rs`) or an isolated `BTreeMap<OsString, OsString>` (in tests) for resolving `HOME`, `DOLGORAE_HOME`, `DOLGORAE_SOCKET`, `DOLGORAE_ACTOR_TOKEN`, `DOLGORAE_SESSION_ID`, and ambient `AQUARIUM_CONTEXT` (strictly on `session start` per `ADR-003` D13) without ever calling `std::env::set_var` or `remove_var` in tests.
     - `pub(crate) async fn run_cli_with_io<I, S>(args: I, env: &CliEnv, stdout: &mut (dyn std::io::Write + Send), stderr: &mut (dyn std::io::Write + Send), ansi_output: bool, drivers_override: Option<Vec<Arc<dyn AgentDriver>>>) -> i32` (MUST be `async fn` so `#[tokio::test]` callers await it directly on the existing Tokio runtime without `"runtime within a runtime"` panics):
       - Calls `Cli::try_parse_from(args)`.
       - Formatting helper for `clap_err`: renders `clap_err.render().ansi()` when `ansi_output` is `true` (preserving 100% of terminal ANSI color styling when invoked from `main()` with `std::io::IsTerminal::is_terminal`), and plain `clap_err.render()` when `ansi_output` is `false` (deterministic plain text in test buffers).
       - On `Err(clap_err)` where `!clap_err.use_stderr()` (`ErrorKind::DisplayHelp` / `ErrorKind::DisplayVersion`): writes rendered `clap_err` to `stdout` and returns exit code **`0`**.
       - On `Err(clap_err)` where `clap_err.use_stderr()` (`clap` grammar/parse errors such as unknown flags `--bogus`, missing required `--workspace`, or unknown subcommands): writes rendered `clap_err` to `stderr` and returns exit code **`2`**.
       - On command execution or post-parse runtime validation `Err(err)` (including unpaired `--instructions-name` / `--instructions-text` in `commands.rs:288-295`, `mcp --mailbox-profile self-only` without `--scoped` in `main.rs:449`, invalid `--output-schema` / `--payload` JSON, or UDS HTTP `4xx`/`5xx` errors): writes `error: {err}\n` to `stderr` and returns exit code **`1`** (matching today's exact binary exit codes).
       - On command execution `Ok(())`: returns exit code **`0`**.
       - **`Command::Mcp` stdio boundary**: `run_cli_with_io` covers `Command::Mcp` flag/env setup and pre-stdio validation (`--mailbox-profile self-only` without `--scoped` -> exit `1`), whereas live MCP JSON-RPC framing in `commands::run_mcp` (`commands.rs:162-166`) continues binding `tokio::io::stdin()` / `tokio::io::stdout()` directly (in-memory MCP stdio stream tests continue calling `dolgorae_mcp::McpServer::run_stdio(reader, writer)` directly).
     - `#[tokio::main] async fn main()` initializes stderr `tracing`, `.await`s `run_cli_with_io` against `std::env::args_os()`, `CliEnv::os()`, real `stdout`/`stderr` (passing `is_terminal()` for ANSI fidelity), and `None`, and calls `std::process::exit(code)` when `code != 0`.
2. **`dolgorae-api` Router Construction Seam (`crates/dolgorae-api/src/{lib.rs,server.rs}`)**:
   - Expose `pub fn build_app_router(engine: Arc<CoreEngine>, heartbeat_interval: Duration) -> axum::Router` from `dolgorae-api` (delegating directly to existing `build_router(AppState { engine, heartbeat_interval })`).
   - Keep `BoundUdsServer::bind` and `BoundUdsServer::serve_until` (`LOCAL_PEERCRED` `verify_peer_uid`, `0700`/`0600` mode checks, non-socket/foreign-socket/live-socket protections, and inode-checked socket unlink on shutdown) 100% unchanged.
3. **Targeted `#[cfg(feature = "test-support")]` Driver Timing Seams (Following `ZcodeAppDriver::with_answer_limit`)**:
   - Follow the established pattern in `crates/drivers/driver-zcode-app/src/lib.rs:76` (`#[cfg(feature = "test-support")] pub fn with_answer_limit`) rather than introducing speculative config structs across all drivers or `#[cfg(test)]`-only methods (which integration tests under `tests/*.rs` cannot see).
   - Add narrow `#[cfg(feature = "test-support")]` builder overrides **only** where integration tests under `tests/*.rs` actually exercise multi-hundred-millisecond or multi-second retry/timeout waits:
     - **`driver-grok-acp`**: add `[features]\ntest-support = []` and `[dev-dependencies]\ndriver-grok-acp = { path = ".", features = ["test-support"] }` to `crates/drivers/driver-grok-acp/Cargo.toml` (matching `driver-zcode-app/Cargo.toml` and explicitly permitted by `check_v2_guards.py` `is_driver_dev_self_dependency` so `clippy` `unexpected_cfgs` passes cleanly), and expose `#[cfg(feature = "test-support")] pub fn with_resume_retry_backoff(self, backoff: Duration) -> Self` overriding the `500 ms` `held_by_other_process` / `quitting_grok` resume retry backoff (`src/launch.rs:208`, `5` attempts; default remains `500 ms`).
     - **`driver-zcode-app`** (which already declares `[features] test-support = []` and its dev self-dependency): expose `#[cfg(feature = "test-support")] pub fn with_close_limit(self, limit: Duration) -> Self` overriding `CLOSE_LIMIT` (`3 s` in `src/session.rs`, exercised by `tests/session_protocol.rs::slow_close`; default remains `3 s`).
4. **Parallel Execution Isolation Boundary & Explicitly Excluded Scope**:
   - Production components below `dolgorae-cli` MUST NOT read process-global `HOME` or `AQUARIUM_CONTEXT` implicitly (`dolgorae-core` and `dolgorae-mcp` enforced statically by `tools/check_v2_guards.py`). Note that `crates/dolgorae-core/src/context.rs:445` (`normalize_workspace_filter`) legitimately calls `std::env::current_dir()` only when resolving a relative non-existent workspace query filter path.
   - Tests running in multi-threaded Cargo test binaries MUST NEVER call `std::env::set_var`, `std::env::remove_var`, or `std::env::set_current_dir`; pass overrides through `CliEnv`, `CoreConfig`, absolute workspace paths, `Driver::with_binary(...)`, or child `Command::env(...)` / `ChildEnvPolicy`.
   - **Explicitly Excluded**:
     - **Binary-fingerprint `probe()` caching**: excluded so `dolgorae serve` runtime behavior and `docs/specs/README.md` §13.2 per-probe `codesign` verification on `ZCode.app` stay 100% unchanged (`ZcodeAppDriver` already caches `version_cache` keyed by `sha256` for `start_session`).
     - Independent deferred items `DF-V2-005` (daemon shutdown concurrency cap / HTTP drain), `DF-V2-007` (in-flight `resume_session` future-drop state split), and `DF-V2-009` (post-Turn-1 mailbox ack / `list_turns` pagination) remain tracked in `docs/deferred-feedback/README.md`.

## 3. Shared Test Doubles, Failure-Preserving Harness, and Prose-Test Conversions

### 3.1 `dolgorae-spi` Shared `FakeDriver` and `FaultStub` (`ADR-002` Decision 2)

1. **`Cargo.toml`, File-Level `#![cfg]`, Unified Feature Graph, & Guard Compliance**:
   - Add `[features]\ntest-support = []` and `[dev-dependencies]\ntokio = { workspace = true }` to `crates/dolgorae-spi/Cargo.toml` (`tokio` is an external non-forbidden dependency, so `check_v2_guards.py` Rule 1a `ws_graph["dolgorae-spi"] == set()` holds AND standalone `cargo test -p dolgorae-spi --lib --features test-support` compiles async `#[tokio::test]` unit tests without relying on `--workspace` feature unification).
   - **Mandatory file-level inner attribute**: Add `#[cfg(feature = "test-support")]\npub mod test_support;` to `crates/dolgorae-spi/src/lib.rs`, AND start `crates/dolgorae-spi/src/test_support.rs` (and any submodules under `src/test_support/`) with **`#![cfg(feature = "test-support")]` on line 1** (matching `crates/drivers/dolgorae-driver-runtime/src/conformance/*.rs`). Because `check_v2_guards.py` scans each `src/**/*.rs` file independently, omitting `#![cfg(feature = "test-support")]` on line 1 would count `test_support.rs` toward `CORE_GROUP_BUDGET` instead of `0` production lines.
   - **Guard rule**: `dolgorae-spi` MUST NOT declare a `dev-dependency` on itself (`is_driver_dev_self_dependency` exempts only `driver-*`).
   - **Consumer & driver `[dev-dependencies]` wiring**:
     - Wire `dolgorae-spi = { workspace = true, features = ["test-support"] }` under `[dev-dependencies]` of `crates/dolgorae-core/Cargo.toml` immediately in `TASK-158` so `cargo test --workspace --lib --bins` (`make test-unit`) activates `dolgorae-spi/test-support` automatically with zero `-p` split.
     - Wire `dolgorae-spi = { workspace = true, features = ["test-support"] }` under `[dev-dependencies]` of `dolgorae-api` and `dolgorae-mcp` in `TASK-160`, all **5 `driver-*` crates** (`driver-codex-app`, `driver-claude-wire`, `driver-agy-acp`, `driver-grok-acp`, `driver-zcode-app`, allowed by `check_v2_guards.py` Rule 1d since `DRIVER_ALLOWED_WS_DEPS` includes `dolgorae-spi`) in `TASK-161` so standalone `cargo test -p driver-*` runs can import `TestTempDir`, and `dolgorae-cli` in `TASK-162`. Keep all `[dependencies]` entries free of `test-support`.
   - **Banned-term rule**: `check_v2_guards.py` scans `#[cfg(feature = "test-support")]` modules in `dolgorae-spi` against `BANNED_TERM_PATTERNS`. `crates/dolgorae-spi/src/test_support.rs` (outside `#[cfg(test)]`) MUST NEVER contain `codex`, `claude`, `agy`, `grok`, `acp`, `app-server`, `thread/`, `session/prompt`, `Carrier`, `ControllerKind`, `zcode`, `herdr_core`, or `libproc`. Use neutral identifiers such as `"fake-driver"`, `"prov-sess-1"`, and `"turn-1"`.
2. **Behavioral Design (`FakeDriver` & `FaultStub`, Zero Call-Count Mocks)**:
   - `FakeDriver`: deterministic in-memory `AgentDriver` + `FakeSessionHandle` maintaining real SPI state invariants:
     - Tracks open/closed state, single active turn enforcement (rejecting overlapping `send_turn` while a turn is open unless completed/interrupted), pending interaction table (validating `answer_interaction` against open interactions and emitting `InteractionResolved(None)` on interrupt/close when configured), recorded `SessionSpec` / `ResumeSpec` / `TurnInput` / `InteractionAnswer` history via async-observable watch/notify channels (eliminating fixed `sleep` polling in callers), and configurable `DriverCapabilities`, `DriverFeatures`, `SessionCapabilities`, `EffectiveSettings`, `TurnAck.effort_applied`, and `ExitProof`.
     - Supports deterministic scripted auto-turn behaviors (for example, auto-completing turns with configurable `AssistantMessage` / `structured_output`, or pausing on an `InteractionRequest` until answered/auto-denied) so multi-turn Core/API/MCP/CLI tests need no inline one-off `AgentDriver` structs.
   - `FaultStub`: composable fault-injection configuration on `FakeDriver` / `FakeSessionHandle` covering:
     - Probe unavailable / probe error;
     - `start_session` / `resume_session` classified `DriverError` (`Auth`, `RateLimit`, `Quota`, `Unsupported`, `ProcessExited`, `Timeout`);
     - `send_turn` synchronous rejection, pre-`TurnStarted` hang/timeout, or post-`TurnStarted` unexpected EOF (`TurnCompleted(Failed)` strictly before `SessionClosed`);
     - `answer_interaction` / `close` error injection.

### 3.2 Short-Path Failure-Preserving `TestTempDir`, Pipe-Draining `DaemonHarness`, and In-Memory `OnceLock` ZCode Template

1. **macOS `AF_UNIX`-safe failure-only artifact retention (`TestTempDir`)**:
   - **Short `/tmp` root on Unix (`SUN_LEN <= 104` bytes)**: On macOS, `std::env::temp_dir()` expands to `/var/folders/.../T/` (~49 bytes), causing nested `<dir>/run/dolgorae.sock` paths (`106..116+` bytes) to fail `bind()` with `AF_UNIX path too long` (`SUN_LEN = 104`). On `#[cfg(unix)]`, `TestTempDir::new(short_label)` MUST create `0700` directories directly under `/tmp` using a compact name `PathBuf::from("/tmp").join(format!("dgt-{label}-{pid}-{seq}"))` (truncating or asserting `label.len() <= 20` so `<dir>/run/dolgorae.sock` stays `<= ~65` bytes; falling back to `std::env::temp_dir()` only on `#[cfg(not(unix))]`).
   - On `Drop`:
     - If `std::thread::panicking()` is `true` OR `std::env::var_os("DOLGORAE_TEST_KEEP_ARTIFACTS").is_some_and(|v| v == "1")`: **do NOT delete the directory**; emit one structured diagnostic block to `eprintln!` naming the preserved directory path, any `state.db` / `*.jsonl` files inside it, and the last 40 lines of `daemon-stderr.log` if present.
     - Otherwise (normal test pass): `let _ = std::fs::remove_dir_all(&self.path);` so passing runs leave zero `/tmp` residue.
2. **Background `stderr` draining and `/v2/health` readiness (`DaemonHarness` in `dolgorae-cli/tests/support/mod.rs`)**:
   - Whenever spawning `dolgorae serve` as a subprocess, redirect or drain `stderr` continuously via a dedicated background reader thread writing to `<home>/daemon-stderr.log` (preventing 64 KiB OS pipe buffer deadlocks and capturing full `tracing` output for post-failure inspection).
   - Replace every bare `while !sock.exists()` readiness loop with bounded `/v2/health` UDS HTTP polling (failing early with the drained `daemon-stderr.log` contents if the child exits prematurely).
3. **In-memory `OnceLock<FakeZcodeTemplate>` with per-test materialization (zero shared on-disk bundle, zero `/tmp` residue)**:
   - Sharing a single on-disk `ZCode.app` directory across tests is **unsafe** for three reasons: (a) `crates/drivers/driver-zcode-app/src/decrypt.rs:58` calls `.env_clear()` and passes only `ELECTRON_RUN_AS_NODE=1`, `HOME`, and `PATH`, so a custom `FAKE_ZCODE_CONFIG_FILE` env var never reaches the decryption helper; (b) `zcode_runtime_env.rs:212` (migrating to `zcode_constraints.rs`) mutates `zcode.cjs` on disk to test binary-update detection; and (c) a `static OnceLock` holding an on-disk `/tmp` directory never runs `Drop`, leaving `/tmp` residue after passing runs.
   - Instead, execute `python3 make_fake_install.py` **at most once per test binary** inside `static FAKE_ZCODE_TEMPLATE: OnceLock<FakeZcodeTemplate>` using a transient staging directory, read the 5 small generated files (`ZCode` wrapper—which locates itself via `$0`—`zcode.cjs`, `zcode-builtin.json`, `setting.json`, `credentials.json`) and their Unix file modes into memory, **remove the transient staging directory immediately before `OnceLock::get_or_init` returns**, and materialize fresh isolated copies into each test's `TestTempDir` via pure Rust file writes (substituting any custom test plan key or writing per-test `<bundle>/Contents/Resources/fake.json` / mutating `zcode.cjs` safely without extra env vars and leaving **`0` `/tmp` directories** when tests pass).

### 3.3 Exact Replacements for the 4 Prose / Source / Indentation Matching Tests (Decision 4A)

| # | Fragile Test Location | Underlying Invariant | Replacement Guard / Behavioral Test |
| --- | --- | --- | --- |
| 1 | `crates/dolgorae-core/src/lib.rs:156` (`core_src_never_reads_home_env_or_dirs`) | `dolgorae-core` never resolves `HOME` from ambient process env (`CoreConfig.home_dir` is the sole authority). | **Static (`test-prepare`)**: Extend `tools/check_v2_guards.py` token scanner across all `crates/dolgorae-core/src/**/*.rs` non-`#[cfg(test)]` tokens to reject ambient `HOME` resolvers—specifically `env::home_dir` (including `std::env::home_dir`), any `use` item importing `home_dir` (including grouped `use std::env::{self, home_dir};`), any bare `home_dir(` call not preceded by `.` or `fn`, `var("HOME")`, `var_os("HOME")`, and `dirs::`—while permitting `CoreConfig.home_dir` field accesses and `home_dir: &Path` identifiers (verified by positive `config.home_dir` + negative grouped-import unit tests in `tools/test_check_v2_guards.py`). **Behavioral (`test-int`)**: `CoreEngine` test verifying role lookup, `Store::open`, and `ArtifactStore` operate strictly under `CoreConfig.home_dir`. |
| 2 | `crates/dolgorae-mcp/tests/mcp_integration.rs:1064-1076` (source scan inside `mcp_context_refs_input_and_r3_17_strict_d11_omission`) | `ADR-003` D13: `dolgorae-mcp` never reads `AQUARIUM_CONTEXT` from its own process environment. | **Static (`test-prepare`)**: Extend `tools/check_v2_guards.py` across `crates/dolgorae-mcp/src/**/*.rs` non-`#[cfg(test)]` tokens to forbid `AQUARIUM_CONTEXT` with unit tests in `tools/test_check_v2_guards.py`. **Behavioral (`test-int`)**: Keep `mcp_context_refs_input_and_r3_17_strict_d11_omission` behavioral assertions (session started via MCP without explicit `context_refs` records `context_refs == []`). |
| 3 | `crates/dolgorae-cli/tests/cli_e2e.rs:2931-2943` (`config.template.yaml` literal placeholder string check in `task156_cli_session_turn_result_and_config_template`) | Repository ships a valid `aquarium.repo-config/v1` `/config.template.yaml` and gitignores `/config.yaml`. | **Static (`test-prepare`)**: Add structural check in `tools/check_v2_guards.py` verifying `/config.template.yaml` exists, declares `schema: aquarium.repo-config/v1` and non-empty `isolation_dir` key (regardless of sample path prose), and `.gitignore` ignores `/config.yaml` (tested in `tools/test_check_v2_guards.py`). Remove the string-matching block from `cli_e2e.rs`. |
| 4 | `crates/dolgorae-api/tests/api_integration.rs:4494-4569` (leading-space YAML line counter in `task156_http_turn_result_and_openapi_contract`) | `docs/protocol/openapi-v2.yaml` is valid YAML with 22 `/v2/*` paths, 27 operations, unique `operationId`s, valid local `$ref`s, and 1:1 registration on the real Axum `Router`. | **Functional Schema + Router Test (`test-int`)**: Add `serde_yaml_ng.workspace = true` to `crates/dolgorae-api/Cargo.toml` `[dev-dependencies]` (`tower.workspace = true` is already in `[dependencies]`). Parse `openapi-v2.yaml` into `serde_yaml_ng::Value`, assert exact paths (`22`), HTTP operations (`27`), unique non-empty `operationId`s, recursive `#/components/...` JSON-Pointer resolution, and dispatch an in-process `tower::ServiceExt::oneshot` request for every `(path, method)` declared in `openapi-v2.yaml` against `dolgorae_api::build_app_router(...)` asserting no declared operation hits the fallback `route not found` (`404`) or `405 Method Not Allowed`. |

## 4. Two-Axis Test Architecture (Layer × Cadence), `Makefile` & `gaori` Spec, and 1:1 Traceability Matrix

### 4.1 Two Orthogonal Axes: Layer (`unit` / `int` / `e2e`) vs. Cadence (`make test` / `make test-deploy`)

`offline` vs. `online` is **not** a pipeline boundary, and `test-offline` / `test-live` targets do not exist. Instead, every test in the workspace is classified along two orthogonal axes:

1. **Axis 1 — Layer Responsibility and Network / External Communication Boundary**:
   - **`unit` (`test-unit`, `test-deploy-unit`)**: Pure internal logic, parsers, state machines, NDJSON framing, JSON schema subset validation, conformance negative controls, and in-process `dolgorae-cli` (`run_cli_with_io` + `CliEnv`) tests inside `[lib]` and `[[bin]]` targets. **MUST NEVER use the network or communicate with external services or LLMs.**
   - **`int` (`test-int`, `test-deploy-int`)**: Multi-module local component integration across real temporary SQLite WAL (`state.db`), local `ArtifactStore`, local UDS/router (`build_app_router` / `BoundUdsServer`), `dolgorae-spi` `FakeDriver`/`FaultStub`, and deterministic local fake-provider stdio scripts (`fake_*.py`). **MUST NEVER use external network egress or invoke real external provider CLIs / LLMs.**
   - **`e2e` (`test-e2e` [`test-e2e-system`], `test-deploy-e2e` [`test-deploy-e2e-system`])**: System end-to-end verification across real compiled binaries (`dolgorae serve`, `dolgorae`, `dolgorae mcp --scoped`), real daemon SQLite databases, and—where needed—network access, real external provider CLIs (`codex`, `claude`, `agy`, `grok`, `/Applications/ZCode.app`), and live LLM turns.
2. **Axis 2 — Execution Cadence and Weight (`make test` vs. `make test-deploy`)**:
   - **Tier 1 — Routine Development, Task Gate, & PR CI (`make test`)**:
     - Executes **`test-prepare` -> `test-unit` -> `test-int` -> `test-e2e` (`test-e2e-system`)** sequentially.
     - Runs on every edit-compile-test loop, every Task (`$aquarium:task-handler`), and pull-request CI (`.github/workflows/ci.yml`).
     - `test-e2e-system` runs the essential, lightweight system E2E checks (`cli_e2e`), while `test-prepare` runs `cargo clippy --workspace --all-targets -- -D warnings`, compiling and linting 100% of `test-deploy` (`deploy_*` and `deploy_live_*`) tests on every `make test` run so deferred heavy tests never bit-rot.
   - **Tier 2 — Exclusive Heavy Closeout & Release Gate (`make test-deploy`)**:
     - Executes **`test-deploy-unit` -> `test-deploy-int` -> `test-deploy-e2e` (`test-deploy-e2e-system`)** sequentially.
     - Runs **exclusively** the heavy, time-consuming, high-payload, or external-LLM tests (marked `#[ignore = "deploy-tier"]` with function prefix `fn deploy_*`, using `fn deploy_live_*` for real external provider CLI / LLM E2E tests) that are skipped during routine `make test`. Zero overlap (`0` tests run twice between `make test` and `make test-deploy`).
     - Executed at **Epic / Initiative closeout** (`$aquarium:epic-handler` final validation, `$aquarium:epic-validator`) and **Version Release QA** (`$aquarium:release-handler`, `$aquarium:release-qa`) via `make test` followed by `make test-deploy` (honoring `AGENTS.md` live-account authorization and read-only host credential rules, never mutating `~/.dolgorae`, `~/.codex`, `~/.gemini`, `~/.grok`, `~/.zcode/v2/{setting.json,credentials.json,provider_config.json}`, or macOS Keychain).
3. **Mechanical `#[ignore]`, Layer Partition, Fail-Closed `DOLGORAE_LIVE_SMOKE`, and Version-Contract Rules (`TASK-157`)**:
   - **No orphaned `#[ignore]` & zero-network layer enforcement**: `tools/check_v2_guards.py` verifies that every `#[ignore]` test function across `crates/**` starts with **`deploy_`** (`deploy_*` for non-network heavy tests across `unit`, `int`, and `e2e`; `deploy_live_*` for external-network / real-provider CLI / LLM tests), and forbids `deploy_live_*` functions anywhere in `src/**/*.rs` (`unit`) or in `test-int` / `test-deploy-int` targets—restricting `deploy_live_*` exclusively to `crates/drivers/driver-*/tests/live_*_constraints.rs` and `crates/dolgorae-cli/tests/activity_status_parity.rs`.
   - **Layer-level target partition check**: `tools/check_v2_guards.py` parses `cargo metadata --no-deps` and verifies that every `[lib]`, `[[bin]]`, and `tests/*.rs` target is assigned to **exactly one architectural layer** (`unit`, `int`, or `e2e-system`) in `Makefile`. Evaluating membership at the layer union (for example, `E2E_SYSTEM_TESTS ∪ LIVE_E2E_TESTS` for `e2e-system`) allows `activity_status_parity` to appear in both `E2E_SYSTEM_TESTS` (for `deploy_* --skip deploy_live_`) and `LIVE_E2E_TESTS` (for `deploy_live_`) within `e2e-system` while guaranteeing zero target overlap across `unit`, `int`, and `e2e-system`.
   - **Dual-safe `DOLGORAE_LIVE_SMOKE=1` fail-closed guard & per-file wiring**:
     - `Makefile`'s `test-deploy-e2e-system` explicitly sets `DOLGORAE_LIVE_SMOKE=1` on the serial `deploy_live_*` command so `make test-deploy` (and `gaori` `deploy`) executes end-to-end as a single command.
     - Every `deploy_live_*` entrypoint MUST fail closed with `assert!(..., "DOLGORAE_LIVE_SMOKE=1 is required to run deploy_live_* external provider/LLM E2E tests")` when `DOLGORAE_LIVE_SMOKE != "1"` (preventing both silent green skips and accidental live-account billing on bare `cargo test -- --ignored`):
       - In `live_{codex,claude,agy,grok}_constraints.rs`: replace `if !live_enabled() { return; }` (and direct `std::env::var("DOLGORAE_LIVE_SMOKE")` early returns in the 3 relocated smoke tests) with `assert!(live_enabled(), ...)`.
       - In `live_zcode_constraints.rs`: `is_live_child(name: &str, extra_env: &[(&str, &str)]) -> bool` (`L82-85`) currently returns `false` silently when `DOLGORAE_LIVE_SMOKE != "1"`; place the fail-closed `assert!` at the top of `is_live_child` so missing `DOLGORAE_LIVE_SMOKE=1` panics immediately while parent-vs-child return semantics (`false` in parent after verifying child `1 passed` + login digests, `true` in child) stay intact.
       - In `activity_status_parity.rs::deploy_live_five_driver_activity_status_parity` (`L647`): replace the direct `if std::env::var("DOLGORAE_LIVE_SMOKE")... { return; }` early return with the fail-closed `assert!`.
   - **Self-re-executing child `--exact` filter sync**:
     - Update the hardcoded child `--exact` test-name strings in `crates/drivers/driver-claude-wire/tests/live_claude_constraints.rs:223` (adding `assert!(stdout.contains("1 passed"), ...)` to match `grok` and `zcode`), `crates/drivers/driver-grok-acp/tests/live_grok_constraints.rs:190`, and all **5 `is_live_child(...)` callsites** in `crates/drivers/driver-zcode-app/tests/live_zcode_constraints.rs` (`L253, L320, L399, L484, L612`).
   - **Contract-based `driver_binary` version & `qualified` assertions (`docs/specs/README.md` §11.1 & §13.1 #15)**:
     - Update all four CLI-versioned live suites—`live_codex_constraints.rs`, `live_claude_constraints.rs`, `live_agy_constraints.rs`, and `live_grok_constraints.rs` (`deploy_live_{codex,claude,agy,grok}_01` and smoke tests; note `live_grok_01` at `L267-271` currently checks `b1.qualified == b2.qualified` without calling `is_version_qualified` directly)—to assert non-empty `driver_binary.version`, exact parity between `probe()` (`caps.cli_version`) and `effective_settings.driver_binary.version` both with and without prior `probe()`, and `bin.qualified == dolgorae_driver_runtime::is_version_qualified(ver, QUALIFIED_VERSIONS)` instead of hardcoding historical version literals (`"0.172.0"`, `"2.1.339"`, `"1.5.25"`). `live_zcode_constraints.rs` retains `"0.18.4"` where `ADR-005` Decision 9 explicitly ties `ToolList::Deny` enforcement to characterized `0.18.4`. Closeout and Release QA reports MUST record each provider CLI's observed `(version, qualified)` tuple explicitly.

### 4.2 Exact Target Specification: `Makefile` and `.gaori/tester.yaml`

#### `Makefile`

All stages use `cargo test --workspace` (`--lib --bins` or `--test <target_name>`) so Cargo resolves a **single unified feature graph** across the entire workspace: once `cargo test --workspace --no-run` builds the workspace test graph, transitioning across `test-unit`, `test-int`, `test-e2e-system`, and `test-deploy-*` emits **`0` `Compiling` lines**.

*(Note: below shows the final `EPIC-041` target list—`40` Cargo test binaries total: `29` `[[test]]` binaries + `10` `[lib]` binaries + `1` `[[bin]]` binary—after `TASK-161` retires the 8 redundant Stage-1 / `*_runtime_env` driver test binaries from the initial `48` binaries. Note that `--workspace --test conformance` selects all 5 driver crates' `conformance` targets simultaneously. During `TASK-157`..`TASK-160`, include `--test codex_driver_integration --test codex_runtime_env --test fake_stdio --test claude_runtime_env --test acp_conformance --test agy_runtime_env --test grok_runtime_env --test zcode_runtime_env` in `DRIVER_INT_TESTS` until `TASK-161` deletes them.)*

```makefile
PYTHON_BIN ?= python3

CORE_INT_TESTS := \
	--test activity_status_tests \
	--test constraints_effective_settings_tests \
	--test core_engine_tests \
	--test inline_instructions_tests \
	--test mailbox_notes_tests \
	--test purge_exit_proof_tests \
	--test store_hardening_tests \
	--test turn_records_tests \
	--test api_integration \
	--test mcp_integration

DRIVER_INT_TESTS := \
	--test conformance \
	--test codex_constraints \
	--test claude_constraints \
	--test agy_constraints \
	--test grok_constraints \
	--test zcode_constraints \
	--test credential_safety \
	--test session_protocol

E2E_SYSTEM_TESTS := \
	--test cli_e2e \
	--test activity_status_parity

LIVE_E2E_TESTS := \
	--test live_codex_constraints \
	--test live_claude_constraints \
	--test live_agy_constraints \
	--test live_grok_constraints \
	--test live_zcode_constraints \
	--test activity_status_parity

.PHONY: format-check test-prepare test-unit test-int test-e2e-system test-e2e \
        test test-deploy-unit test-deploy-int test-deploy-e2e-system \
        test-deploy-e2e test-deploy

format-check:
	cargo fmt --all -- --check

test-prepare:
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets -- -D warnings
	$(PYTHON_BIN) tools/check_v2_guards.py

test-unit:
	cargo test --workspace --lib --bins
	$(PYTHON_BIN) -m unittest discover -s tools -p 'test_*.py' -v

test-int:
	cargo test --workspace $(CORE_INT_TESTS) $(DRIVER_INT_TESTS)

test-e2e-system:
	cargo test --workspace $(E2E_SYSTEM_TESTS)

test-e2e: test-e2e-system

test: test-prepare test-unit test-int test-e2e

test-deploy-unit:
	cargo test --workspace --lib --bins -- --ignored deploy_

test-deploy-int:
	cargo test --workspace $(CORE_INT_TESTS) $(DRIVER_INT_TESTS) -- --ignored deploy_

test-deploy-e2e-system:
	cargo test --workspace $(E2E_SYSTEM_TESTS) -- --ignored deploy_ --skip deploy_live_
	DOLGORAE_LIVE_SMOKE=1 cargo test --workspace $(LIVE_E2E_TESTS) -- --ignored deploy_live_ --test-threads=1

test-deploy-e2e: test-deploy-e2e-system

test-deploy: test-deploy-unit test-deploy-int test-deploy-e2e
```

#### `.gaori/tester.yaml`

```yaml
version: 2
commands:
  full:
    command: ["make", "test"]
    tags: [full, quality]
    parser: generic
    timeout_sec: 3600
  prepare:
    command: ["make", "test-prepare"]
    tags: [prepare, lint, guards, rust, python, quality]
    parser: generic
    timeout_sec: 600
  format-check:
    command: ["make", "format-check"]
    tags: [format, rust, quality]
    parser: generic
    timeout_sec: 300
  unit:
    command: ["make", "test-unit"]
    tags: [unit, rust, python]
    parser: generic
    timeout_sec: 1800
  integration:
    command: ["make", "test-int"]
    tags: [integration, rust]
    parser: generic
    timeout_sec: 1800
  e2e:
    command: ["make", "test-e2e"]
    tags: [e2e, system, rust, python]
    parser: generic
    timeout_sec: 1800
  e2e-system:
    command: ["make", "test-e2e-system"]
    tags: [e2e, system, rust, python]
    parser: generic
    timeout_sec: 1800
  deploy:
    command: ["make", "test-deploy"]
    tags: [deploy, release, heavy, quality]
    parser: generic
    timeout_sec: 7200
  deploy-unit:
    command: ["make", "test-deploy-unit"]
    tags: [deploy, unit, heavy, rust]
    parser: generic
    timeout_sec: 1800
  deploy-integration:
    command: ["make", "test-deploy-int"]
    tags: [deploy, integration, heavy, rust]
    parser: generic
    timeout_sec: 1800
  deploy-e2e:
    command: ["make", "test-deploy-e2e"]
    tags: [deploy, e2e, system, heavy, rust, python]
    parser: generic
    timeout_sec: 3600
  deploy-e2e-system:
    command: ["make", "test-deploy-e2e-system"]
    tags: [deploy, e2e, system, heavy, rust, python]
    parser: generic
    timeout_sec: 3600
```

### 4.3 `make test-deploy` Heavy & External-LLM Placement Catalog (`unit` -> `int` -> `e2e`)

Tests assigned to `make test-deploy` MUST leave a fast, representative functional/boundary test in routine `make test` so routine development never loses contract safety, while enforcing zero network / external communication in `unit` and `int` and grouping heavy system matrices plus real external LLM E2E verification into `test-deploy-e2e`:

| Deploy Stage | `deploy_*` Test Function(s) & Crate | Heavy / External Workload Moved Out of Routine `make test` | Fast Counterpart Kept in Routine `make test` |
| --- | --- | --- | --- |
| **`test-deploy-unit`** *(Zero network)* | `dolgorae-driver-runtime` (`probe::tests::deploy_sha256_multi_megabyte_streaming_chunks`, `framing::tests::deploy_ndjson_max_line_boundary_stress`) & `dolgorae-core` (`schema::tests::deploy_deep_schema_and_high_cardinality_validation_stress`) | Multi-megabyte streaming digest chunks, `DEFAULT_MAX_LINE_BYTES` large-allocation NDJSON boundary buffers, and high-cardinality schema stress. | `64 KiB + 1` streaming boundary check, normal/malformed NDJSON framing unit tests, and JSON schema subset rules in `test-unit`. |
| **`test-deploy-int`** *(Zero network)* | `dolgorae-api` (`api_integration.rs::deploy_http_8mib_body_and_64mib_artifact_stream_saturation`, `deploy_sse_broadcast_lag_recovers_without_silent_gap`) | Allocating `> 8 MiB` JSON bodies, streaming `> 64 MiB` (`258 × 256 KiB`) chunks over local UDS, and saturating local UDS buffers with `2 × 1.28 MiB` bursts (`40 × 32 KiB`). | Fast configurable byte-cap `413` checks (`max_mailbox_message_bytes = 128`), normal artifact upload/slice read, and SSE `Last-Event-ID` replay + pruned-cursor `refresh_required` in `test-int`. |
| **`test-deploy-int`** *(Zero network)* | `dolgorae-core` (`core_engine_tests.rs` / `purge_exit_proof_tests.rs`: `deploy_streaming_artifacts_64mib_cap_and_concurrent_purge_soak`, `deploy_sqlite_historical_v1_through_v8_full_migration_matrix`) | Writing `> 64 MiB` temporary streams to disk, slow-stream vs. concurrent purge/spill soak, and exhaustive multi-hop historical SQLite `v1..v8` backfill permutations. | Normal `0600` artifact creation, SHA-256 dedup, tree scope isolation, shared/unshared purge semantics, and representative SQLite schema open/migration tests across all 8 `dolgorae-core` integration targets in `test-int`. |
| **`test-deploy-int`** *(Zero network)* | `dolgorae-mcp` (`mcp_integration.rs::deploy_mcp_large_artifact_and_self_only_multipage_soak`) | Multi-hundred-KiB (`400 KiB` timeline + `300 KiB` UTF-8 + `300 KiB` binary + `8 × 48 KiB` + `260 KiB` `self_only`) multi-page pagination soak. | Single `> 256 KiB` spill-envelope round-trip and UTF-8/hex boundary correctness check in `test-int`. |
| **`test-deploy-int`** *(Zero network)* | `6` sabotaged-subprocess negative-control functions across the 5 `driver-*/tests/conformance.rs` files: `deploy_{codex,agy,grok}_negative_control_violated_invariants_fail_conformance_suite` (`3`), `deploy_claude_negative_control_violated_invariants_fail_conformance_suite` + `deploy_claude_constraint_negative_controls_catch_violated_invariants` (`2`), and `deploy_zcode_negative_controls_fail_the_matching_scenario` (`1`, renamed from `negative_controls_fail_the_matching_scenario`) | Spawning `30+` sabotaged local fake-provider Python subprocesses across 5 drivers to re-test conformance harness failure detection. | All `18` positive base + constraint conformance scenarios (`01`–`18`) on all 5 drivers in `test-int`, PLUS all `14` in-memory conformance negative-control unit tests in `test-unit`. |
| **`test-deploy-e2e`** (`test-deploy-e2e-system`) | `dolgorae-cli` (`activity_status_parity.rs::deploy_five_driver_activity_status_parity`, `deploy_five_driver_caller_mcp_forwarding_and_capabilities` [moved in `TASK-157`]; `cli_e2e.rs::deploy_five_driver_denial_and_post_denial_schema_mismatch_matrix` [moved in `TASK-162`]) | Spawning multiple daemons and running `35+` full-stack provider subprocess turns, restarts, custom Python stream wrappers, and 5-driver cross-product matrices (`14.9 s+`). | Essential lightweight `cli_e2e.rs` system suite in `test-e2e-system` (real `dolgorae serve` startup, `DaemonLock`, exit codes `0`/`1`/`2`, `codex-app` & `zcode-app` headless cycle, real `--scoped` MCP pipe auth, `SIGTERM` detach/restart/resume, 5-driver `probe()`/`AQUARIUM_CONTEXT` propagation, unsigned ZCode non-daemon list, and single-daemon `turn-result` E2E) + `activity_status_tests.rs` in `test-int`. |
| **`test-deploy-e2e`** (`test-deploy-e2e-system`, serial `--test-threads=1`, `DOLGORAE_LIVE_SMOKE=1`) | All 5 `driver-*/tests/live_<driver>_constraints.rs` (`28` `deploy_live_*` tests) & `dolgorae-cli/tests/activity_status_parity.rs` (`deploy_live_five_driver_activity_status_parity`) | Invoking real installed external provider CLIs (`codex`, `claude`, `agy`, `grok`, `/Applications/ZCode.app`), real LLM turns, and real network/web-search verification in isolated temporary workspaces at Epic closeout and Release QA. | All `18` deterministic local fake-provider conformance scenarios + per-driver constraint tests (`test-int`) and the 4 essential system E2E checks (`test-e2e-system`). |

### 4.4 Complete 1:1 Test Traceability Matrix (Zero Silent Coverage Loss)

The implementing AI MUST verify every row below—including confirming assertion-level parity for every row marked `Deduplicate` against the named shared conformance scenario—before deleting, moving, or re-tiering any test function. No unique edge case may be dropped.

#### 4.4.1 Driver Suite Consolidation Matrix (`TASK-157` Live Relocation + `TASK-161` Redundant Binary Retirement)

Target layout per driver crate (`20` driver `[[test]]` binaries + `5` `live_*` binaries -> `12` driver `[[test]]` binaries + `5` `live_*` binaries; workspace total `48 -> 40` test binaries):
- `codex-app`, `claude-wire`, `agy-acp`, `grok-acp`: **`3` test binaries each** (`conformance.rs` [`int`], `<driver>_constraints.rs` [`int`], `live_<driver>_constraints.rs` [`deploy-e2e`]).
- `zcode-app`: **`5` test binaries** (`conformance.rs` [`int`], `zcode_constraints.rs` [`int`], `credential_safety.rs` [`int`], `session_protocol.rs` [`int`], `live_zcode_constraints.rs` [`deploy-e2e`]).
- Retired redundant Cargo test binaries (`8` binaries, `57` test functions total, removed in `TASK-161`):
  1. `crates/drivers/driver-codex-app/tests/codex_driver_integration.rs`
  2. `crates/drivers/driver-codex-app/tests/codex_runtime_env.rs`
  3. `crates/drivers/driver-claude-wire/tests/fake_stdio.rs`
  4. `crates/drivers/driver-claude-wire/tests/claude_runtime_env.rs`
  5. `crates/drivers/driver-agy-acp/tests/acp_conformance.rs`
  6. `crates/drivers/driver-agy-acp/tests/agy_runtime_env.rs`
  7. `crates/drivers/driver-grok-acp/tests/grok_runtime_env.rs`
  8. `crates/drivers/driver-zcode-app/tests/zcode_runtime_env.rs`

Every single function in those 8 retired files (plus the existing `live_*` suites) maps 1:1 as follows:

| Source File :: Function | Disposition | Exact Destination / Authoritative Coverage |
| --- | --- | --- |
| `codex_driver_integration.rs::probe_and_missing_binary_behave_cleanly` | Deduplicate | Covered by `driver-codex-app/tests/conformance.rs` Base Scenario `01` (`scenario_01_probe_and_unavailable_binary`). |
| `codex_driver_integration.rs::streaming_deltas_tool_activity_usage_output_schema_and_unknown_notification` | Deduplicate + unit check | Covered by Base Scenario `03`; preserve unknown-notification -> `NormalizedEvent::Unknown` assertion as a unit test in `driver-codex-app/src/translate.rs`. |
| `codex_driver_integration.rs::mcp_actor_token_passed_via_stdin_never_in_argv` | Migrate unique argv/stdin check | Merge into `codex_constraints.rs` (`task126_caller_mcp_attach_tool_counts_allow_rule_and_secret_redaction`) confirming `DOLGORAE_ACTOR_TOKEN` never appears in spawned `argv`. |
| `codex_driver_integration.rs::interactive_allow_and_deny_across_all_five_request_kinds` | Migrate 5-kind wire mapping | Base Scenario `08` covers interactive allow/deny lifecycle; preserve all 5 Codex wire request-kind translations in `driver-codex-app/src/translate.rs` unit tests or `codex_constraints.rs`. |
| `codex_driver_integration.rs::auto_deny_policy_declines_all_requests_with_audit_trail` | Deduplicate | Covered by `conformance.rs` Base Scenario `08` (`auto_deny`). |
| `codex_driver_integration.rs::auto_approve_scoped_allows_in_workspace_denies_escapes_and_escalations` | Deduplicate | Covered by `conformance.rs` Base Scenario `08` (`auto_approve_scoped`). |
| `codex_driver_integration.rs::readonly_safety_floor_hard_denies_file_changes_under_interactive_and_scoped` | Deduplicate | Covered by `conformance.rs` Base Scenario `08` (`ReadOnly` safety floor). |
| `codex_driver_integration.rs::server_request_resolved_emits_none_and_rejects_late_answer_without_stdin_write` | Migrate unique wire frame | Move `serverRequest/resolved` -> `InteractionResolved(None)` + late-answer no-stdin-write test into `codex_constraints.rs`. |
| `codex_driver_integration.rs::interrupt_turn_resume_session_and_crash_emits_session_closed` | Deduplicate | Covered by `conformance.rs` Base Scenarios `04` and `05`. |
| `codex_driver_integration.rs::pgid_teardown_reaps_grandchild_sleeper_process` | Deduplicate | Covered by `conformance.rs` Base Scenario `10`. |
| `codex_driver_integration.rs::provider_env_hygiene_probe_start_and_resume` | Deduplicate | Covered by `conformance.rs` Base Scenario `02`. |
| `codex_driver_integration.rs::task136_codex_extended_tool_activity_web_search_actions_mcp_and_declined` | Migrate unique `TASK-136` coverage | Move verbatim into `codex_constraints.rs`. |
| `codex_driver_integration.rs::live_codex_smoke_opt_in` (`#[ignore]`) | Move to `test-deploy-e2e` (`TASK-157`) | Move into `crates/drivers/driver-codex-app/tests/live_codex_constraints.rs` as `deploy_live_codex_smoke` (fail-closed `DOLGORAE_LIVE_SMOKE=1` assert + `is_version_qualified` contract check). |
| `codex_runtime_env.rs::strips_all_five_api_keys_and_enforces_aquarium_context_across_probe_start_and_resume` | Deduplicate | Covered by `conformance.rs` Base Scenario `02`. |
| `codex_runtime_env.rs::close_records_leader_exit_and_empty_pgid_proof` | Deduplicate | Covered by `conformance.rs` Base Scenario `10`. |
| `codex_runtime_env.rs::codex_conformance_features_eof_open_turn_errors_single_turn_and_failed_submission` | Deduplicate | Covered by `conformance.rs` Base Scenarios `01`, `05`, `06`, `07`, and `09`. |
| `fake_stdio.rs::probe_succeeds_and_reports_claude_capabilities` | Deduplicate | Covered by `driver-claude-wire/tests/conformance.rs` Base Scenario `01`. |
| `fake_stdio.rs::launch_flags_zero_secrets_in_argv_and_cleanup_on_close_and_drop` | Migrate `0700` `--mcp-config` cleanup | Move private `0700` `--mcp-config` temp-dir cleanup & zero-argv-secret check into `claude_constraints.rs`. |
| `fake_stdio.rs::streaming_deltas_tool_activity_structured_output_usage_unknown_and_init_on_first_turn` | Deduplicate | Covered by `conformance.rs` Base Scenario `03` + `translate.rs` unknown-event unit test. |
| `fake_stdio.rs::interactive_allow_echoes_updated_input_and_deny_sends_deny` | Migrate `updatedInput` wire check | Preserve `can_use_tool` mandatory `updatedInput` dict echo assertion in `claude_constraints.rs` or `conformance.rs`. |
| `fake_stdio.rs::auto_deny_policy_automatically_denies_with_audit_events` | Deduplicate | Covered by `conformance.rs` Base Scenario `08`. |
| `fake_stdio.rs::auto_approve_scoped_allows_inside_edit_denies_outside_edit_and_denies_unsandboxed_bash` | Deduplicate | Covered by `conformance.rs` Base Scenario `08`. |
| `fake_stdio.rs::readonly_safety_floor_disallows_write_tools_hard_denies_and_completes_assistant_message` | Deduplicate | Covered by `conformance.rs` Base Scenario `08`. |
| `fake_stdio.rs::control_cancel_request_resolves_none_and_late_answer_errors_without_writing_stdin` | Migrate unique wire frame | Move Claude `control_cancel_request` -> `InteractionResolved(None)` + late-answer rejection test into `claude_constraints.rs`. |
| `fake_stdio.rs::interrupt_turn_resume_session_and_unexpected_crash_emit_expected_events` | Deduplicate | Covered by `conformance.rs` Base Scenarios `04` and `05`. |
| `fake_stdio.rs::pgid_teardown_reaps_grandchild_sleeper_process` | Deduplicate | Covered by `conformance.rs` Base Scenario `10`. |
| `fake_stdio.rs::unknown_control_request_replies_with_error_response_and_emits_unknown` | Migrate unique wire frame | Move unknown `control_request` error-reply + `NormalizedEvent::Unknown` test into `claude_constraints.rs`. |
| `fake_stdio.rs::provider_env_hygiene_probe_start_and_resume` | Deduplicate | Covered by `conformance.rs` Base Scenario `02` + `claude_constraints.rs::claude_billing_and_cloud_env_vars_are_stripped_across_all_four_spawn_paths`. |
| `fake_stdio.rs::live_claude_smoke_opt_in` (`#[ignore]`) | Move to `test-deploy-e2e` (`TASK-157`) | Move into `crates/drivers/driver-claude-wire/tests/live_claude_constraints.rs` as `deploy_live_claude_smoke` (fail-closed `DOLGORAE_LIVE_SMOKE=1` assert + `is_version_qualified` contract check). |
| `claude_runtime_env.rs::strips_all_five_api_keys_and_enforces_aquarium_context_across_probe_start_and_resume` | Deduplicate | Covered by `conformance.rs` Base Scenario `02`. |
| `claude_runtime_env.rs::effective_settings_reports_driver_binary_identity_with_and_without_probe` | Deduplicate | Covered by `conformance.rs` Constraint Scenario `11`. |
| `claude_runtime_env.rs::close_records_exit_proof_is_concurrent_and_idempotent_and_drop_reaps_grandchild` | Deduplicate | Covered by `conformance.rs` Base Scenario `10`. |
| `acp_conformance.rs::probe_available_missing_and_failing_binaries` | Deduplicate | Covered by `driver-agy-acp/tests/conformance.rs` Base Scenario `01`. |
| `acp_conformance.rs::interleaved_updates_mcp_env_array_zero_argv_secrets_and_schema_prompt` | Migrate unique ACP `[{"name","value"}]` check | Preserve ACP `mcpServers[].env` name/value array wire shape & zero-argv-secret assertion in `agy_constraints.rs`. |
| `acp_conformance.rs::interactive_allow_and_deny_use_opaque_ids_and_map_back_privately` | Deduplicate | Covered by `conformance.rs` Base Scenario `08`. |
| `acp_conformance.rs::auto_deny_and_auto_approve_scoped_enforce_unsandboxed_command_and_path_bounds` | Deduplicate | Covered by `conformance.rs` Base Scenario `08`. |
| `acp_conformance.rs::readonly_safety_floor_hard_denies_edits_under_interactive_and_scoped_policies` | Deduplicate | Covered by `conformance.rs` Base Scenario `08`. |
| `acp_conformance.rs::readonly_enforces_set_mode_and_fails_closed_when_unadvertised` | Migrate unique Agy mode gate | Move `ReadOnly` `session/set_mode("default")` fail-closed unadvertised-mode test into `agy_constraints.rs`. |
| `acp_conformance.rs::interrupt_turn_cancels_pending_permission_and_rejects_late_answer_without_writing` | Deduplicate | Covered by `conformance.rs` Base Scenario `04`; keep late-answer no-stdin-write check in `agy_constraints.rs` if not covered. |
| `acp_conformance.rs::conditional_resume_and_close_honor_advertised_session_capabilities` | Deduplicate | Covered by `driver-agy-acp/tests/conformance.rs::session_capabilities_reflect_dynamic_resume_and_effort_advertisement` and Base Scenario `10`. |
| `acp_conformance.rs::unknown_update_maps_to_unknown_and_crash_emits_session_closed` | Deduplicate | Covered by `conformance.rs` Base Scenario `05` + `translate.rs` unknown-update unit test. |
| `acp_conformance.rs::pgid_teardown_reaps_grandchild_sleeper_on_close_and_drop` | Deduplicate | Covered by `conformance.rs` Base Scenario `10`. |
| `acp_conformance.rs::readonly_hard_denies_switch_mode_and_scoped_never_selects_allow_always` | Migrate unique Agy `switch_mode` / `allow_always` guard | Move verbatim into `agy_constraints.rs`. |
| `acp_conformance.rs::provider_env_hygiene_probe_start_and_resume` | Deduplicate | Covered by `conformance.rs` Base Scenario `02` + `agy_constraints.rs`. |
| `acp_conformance.rs::live_agy_acp_smoke` (`#[ignore]`) | Move to `test-deploy-e2e` (`TASK-157`) | Move into `crates/drivers/driver-agy-acp/tests/live_agy_constraints.rs` as `deploy_live_agy_acp_smoke` (fail-closed `DOLGORAE_LIVE_SMOKE=1` assert + `is_version_qualified` contract check). |
| `agy_runtime_env.rs::strips_all_five_api_keys_and_enforces_aquarium_context_across_probe_start_and_resume` | Deduplicate | Covered by `conformance.rs` Base Scenario `02`. |
| `agy_runtime_env.rs::close_records_exit_proof_reaps_grandchild_and_is_concurrent_and_idempotent` | Deduplicate | Covered by `conformance.rs` Base Scenario `10`. |
| `agy_runtime_env.rs::effective_settings_reports_driver_binary_identity_with_and_without_probe` | Deduplicate | Covered by `conformance.rs` Constraint Scenario `11`. |
| `grok_runtime_env.rs::strips_all_seven_api_keys_and_enforces_aquarium_context_across_probe_auth_start_and_resume` | Migrate 4-spawn `whoami`/`about` env check | Move Grok's `grok whoami` / `grok about` auth-helper env-scrubbing assertion into `grok_constraints.rs` (Base Scenario `02` covers `probe`/`start`/`resume`). |
| `grok_runtime_env.rs::close_records_exit_proof_reaps_grandchild_and_is_concurrent_and_idempotent` | Deduplicate | Covered by `conformance.rs` Base Scenario `10`. |
| `grok_runtime_env.rs::effective_settings_reports_driver_binary_identity_with_and_without_probe` | Deduplicate | Covered by `conformance.rs` Constraint Scenario `11`. |
| `zcode_runtime_env.rs::child_processes_get_a_clean_environment` | Migrate ZCode prefix env check | Move ZCode-specific `ZCODE_*`/`ZAI_*`/`BIGMODEL_*`/`GLM_*`/`NODE_OPTIONS` scrubbing check into `zcode_constraints.rs`. |
| `zcode_runtime_env.rs::binary_identity_is_the_app_server_script_and_is_checked_again_after_an_update` | Migrate `zcode.cjs` update check | Move into `zcode_constraints.rs` (per-test materialized copy from in-memory `OnceLock<FakeZcodeTemplate>` supports `zcode.cjs` edits safely). |
| `zcode_runtime_env.rs::bin_override_replaces_only_the_launched_command` | Migrate `DOLGORAE_ZCODE_BIN` precedence | Move into `zcode_constraints.rs`. |
| `zcode_runtime_env.rs::bin_found_through_a_relative_path_is_the_same_program_for_probe_and_session` | Migrate relative `BIN` check | Move into `zcode_constraints.rs`. |
| `zcode_runtime_env.rs::probe_reports_an_unusable_installation_without_failing` | Migrate `TASK-152` probe check | Move into `credential_safety.rs` or `zcode_constraints.rs`. |
| `zcode_runtime_env.rs::provider_files_are_private_and_live_as_long_as_the_process` | Migrate `0600`/`0700` catalog lifetime check | Move into `zcode_constraints.rs`. |
| `live_{codex,claude,agy,grok,zcode}_constraints.rs::live_*_01..05` (`25` `#[ignore]` functions) | Reclassify out of `int` into `test-deploy-e2e` (`TASK-157`) | Rename `live_*` -> `deploy_live_*`, enforce fail-closed `DOLGORAE_LIVE_SMOKE=1` `assert!` (in `live_enabled()` and `live_zcode_constraints.rs::is_live_child`), sync `--exact` child filters (`claude:223`, `grok:190`, and all 5 `zcode` `is_live_child` callsites at `253, 320, 399, 484, 612`, adding `"1 passed"` check to `claude`), align `codex`/`claude`/`agy`/`grok` version checks to `is_version_qualified`, exclude `live_*_constraints` from `int`, and execute serially (`--test-threads=1`) in `test-deploy-e2e-system`. |

#### 4.4.2 `dolgorae-cli` Pyramid & `test-deploy` Rebalancing Matrix (`TASK-157` Parity Move + `TASK-162` Async In-Process CLI Migration)

All in-process CLI tests below run inside `dolgorae-cli`'s existing `[[bin]]` test target (`crates/dolgorae-cli/src/{main.rs,commands.rs}` `#[cfg(test)]` via `cargo test --workspace --lib --bins` in `test-unit`, awaiting `run_cli_with_io` directly, zero network, zero OS subprocesses, and **zero added Cargo test binaries**):

| Current `cli_e2e.rs` / `activity_status_parity.rs` Test | Target Tier, Layer & Location | Rationale |
| --- | --- | --- |
| `cli_version_flags_and_subcommand_emit_consistent_v_prefixed_version` | **`make test-unit`** (`crates/dolgorae-cli/src/main.rs` `#[cfg(test)]` via `run_cli_with_io`, zero network) | Pure flag parsing, exit codes `0` (`--help`/`--version`) & `2` (unknown/missing `clap` args), and output formatting (`--version`, `-V`, `version`, `version --json`); real-binary `0`/`1`/`2` exit-code check also covered in `cli_e2e.rs`. |
| `cli_artifact_read_raw_and_json_pagination_are_lossless` | **`make test-unit`** (`crates/dolgorae-cli/src/commands.rs` `#[cfg(test)]` over in-process local UDS + `FakeDriver` + `run_cli_with_io`, zero network) | Tests CLI `artifact read` UTF-8 boundary alignment and `hex` fallback without spawning daemon/CLI OS subprocesses (`api_integration.rs` covers `/v2/artifacts` in `test-int`). |
| `cli_session_start_ambient_merge_diagnostics_and_list_filters` | **`make test-unit`** (`crates/dolgorae-cli/src/commands.rs` `#[cfg(test)]` via `CliEnv` + `FakeDriver`, zero network) | Tests CLI `AQUARIUM_CONTEXT` merge/diagnostics (9 sub-cases), deleted-workspace filter, and human output deterministically in-process without `std::env` mutation. |
| `cli_session_purge_and_exit_proof_json_and_human` | **`make test-unit`** (`crates/dolgorae-cli/src/commands.rs` `#[cfg(test)]`, zero network) | Tests CLI `session purge` / `close` / `get` JSON and human `exit_proof` formatting + `404`/`409` exit code `1` against `FakeDriver` (`purge_exit_proof_tests.rs` & `api_integration.rs` cover `test-int`). |
| `cli_session_start_inline_instructions_json_human_and_unpaired_flags` | **`make test-unit`** (`crates/dolgorae-cli/src/commands.rs` `#[cfg(test)]`, zero network) | Verifies unpaired `--instructions-*` runtime error exit code **`1`** (`commands.rs:288-295`), `--role` conflict exit code **`1`**, unknown/missing-arg `clap` errors exit code **`2`**, and JSON/human formatting (`inline_instructions_tests.rs` & `api_integration.rs` cover `test-int`). |
| `cli_mailbox_tools_kind_human_output_and_scoped_self_only_mcp` | **`make test-unit`** (`crates/dolgorae-cli/src/commands.rs` `#[cfg(test)]` for `--mailbox-tools`, `mailbox-send --kind`, `mcp --mailbox-profile self-only` without `--scoped` exit code `1`, human output, and in-process `McpServer::run_stdio` `self-only` tool list) | Real `--scoped` subprocess pipe auth stays in `cli_serve_duplicate_lock...` in `test-e2e-system`; `mailbox_notes_tests.rs` & `mcp_integration.rs` cover `test-int`. |
| `task120_cli_session_activity_json_and_human_output` | **`make test-unit`** (`crates/dolgorae-cli/src/commands.rs` `#[cfg(test)]`, zero network) | CLI `session activity` JSON and human formatting (`activity_status_tests.rs` covers `test-int`; 5-driver parity runs in `activity_status_parity.rs`). |
| `cli_session_answer_optional_expected_session_revision` | **`make test-unit`** (`crates/dolgorae-cli/src/commands.rs` `#[cfg(test)]`, zero network) | CLI `session answer` with/without `--expected-session-revision` against `FakeDriver`. |
| `cli_driver_list_without_daemon_reports_an_unsigned_zcode_bundle_as_unavailable` | **`make test-e2e`** (`test-e2e-system`, `cli_e2e.rs` with in-memory `OnceLock` ZCode template materialized into `TestTempDir`) | Lightweight, essential real-binary E2E check (`TASK-152`): proves non-daemon `dolgorae driver list` refuses an unsigned `ZCode.app` bundle without hiding the other 4 drivers. |
| `cli_serve_duplicate_lock_headless_session_scoped_mcp_and_sigterm` | **`make test-e2e`** (`test-e2e-system`, `cli_e2e.rs` with `DaemonHarness` stderr drain + `/v2/health` + `OnceLock` ZCode template + real-binary exit codes `0`/`1`/`2` verification) | Canonical full-binary system E2E: real `dolgorae serve`, duplicate lock rejection, real binary exit codes `0`/`1`/`2`, `codex-app` & `zcode-app` headless turns, real `dolgorae mcp --scoped` stdio subprocess auth, `SIGTERM` detach to `idle`, restart, and `resume`. |
| `e2e_context_propagation_filters_probe_resume_and_mcp_injection` | **`make test-e2e`** (`test-e2e-system`, `cli_e2e.rs` with `DaemonHarness` + `OnceLock` ZCode template) | Essential cross-process security E2E (`TASK-140`): 5-driver `probe()` poison scrubbing + start/resume/injected-MCP `AQUARIUM_CONTEXT` delivery. |
| `task156_cli_session_turn_result_and_config_template` (minus removed `#3` prose check) + single-daemon turn-record smoke | **`make test-e2e`** (`test-e2e-system`, `cli_e2e.rs::cli_e2e_turn_records_and_turn_result_smoke`) | Fast single-daemon system E2E proving `session turns`, `turn-get`, and `turn-result` end-to-end, while moving the multi-daemon custom-Python-wrapper 5-provider denial matrix to `test-deploy-e2e`. |
| `cli_session_turns_and_turn_get_json_and_human` (multi-daemon 5-provider denial & post-denial schema-mismatch matrix) | **`make test-deploy-e2e`** (`test-deploy-e2e-system`, `cli_e2e.rs::deploy_five_driver_denial_and_post_denial_schema_mismatch_matrix`, moved in `TASK-162`) | Heavy multi-daemon + custom-Python-wrapper 5-provider cross-product matrix run at Epic closeout & Release QA. |
| `activity_status_parity.rs::five_driver_activity_status_parity_offline` & `task153_five_driver_caller_mcp_forwarding_and_capabilities_offline` | **`make test-deploy-e2e`** (`test-deploy-e2e-system`, renamed `deploy_five_driver_activity_status_parity` & `deploy_five_driver_caller_mcp_forwarding_and_capabilities` in **`TASK-157`**) | Exhaustive 5-driver × 7-scenario (`35+` turn/restart/SSE-replay, `14.9 s`) cross-product parity sweep moved immediately in `TASK-157` to `test-deploy-e2e-system` (fast `activity_status` state-machine coverage runs on every `make test` in `dolgorae-core` unit + `activity_status_tests.rs`). |
| `activity_status_parity.rs::five_driver_activity_status_parity_live_opt_in` (`#[ignore]`) | **`make test-deploy-e2e`** (`test-deploy-e2e-system`, renamed `deploy_live_five_driver_activity_status_parity` in `TASK-157`, serial `--test-threads=1`, fail-closed `DOLGORAE_LIVE_SMOKE=1` assert) | Real 5-provider external CLI / LLM parity verification executed in `test-deploy-e2e-system` at Epic/Initiative closeout and Release QA. |

## 5. Sequential Task Breakdown (`EPIC-041`: `TASK-157`..`TASK-162`)

### TASK-157: Align Unified-`--workspace` Two-Tier `Makefile` and `gaori` Pipeline (`test` & `test-deploy`), Tier Heavy/Live E2E Targets, and Harden `test-prepare` Static Guards

- **Depends on**: `EPIC-040` (`TASK-156`).
- **Scope**:
  1. Update `Makefile` (`format-check`, `test-prepare`, `test-unit`, `test-int`, `test-e2e-system`, `test-e2e`, `test`, `test-deploy-unit`, `test-deploy-int`, `test-deploy-e2e-system`, `test-deploy-e2e`, `test-deploy` — zero `test-offline` or separate `test-live` target) to use `cargo test --workspace` across every stage (`0` `Compiling` lines across stages after `cargo test --workspace --no-run`), include all **8** `dolgorae-core` integration targets in `CORE_INT_TESTS`, exclude all `live_*_constraints` binaries from `test-int` / `test-deploy-int`, and align `.gaori/tester.yaml` (`version: 2`, removing `PYTHON_BIN=.venv/bin/python` hardcoding across `full`, `prepare`, `format-check`, `unit`, `integration`, `e2e`, `e2e-system`, `deploy`, `deploy-unit`, `deploy-integration`, `deploy-e2e`, `deploy-e2e-system`).
  2. Tier the `2` heavy offline 5-driver cross-product suites in `crates/dolgorae-cli/tests/activity_status_parity.rs` (`deploy_five_driver_activity_status_parity`, `deploy_five_driver_caller_mcp_forwarding_and_capabilities`) into `test-deploy-e2e-system` (`#[ignore = "deploy-tier"]`) right away.
  3. Move the `3` Stage-1 live LLM smoke tests (`live_codex_smoke_opt_in`, `live_claude_smoke_opt_in`, `live_agy_acp_smoke`) out of mixed driver integration binaries into `live_{codex,claude,agy}_constraints.rs`, rename all `29` real external provider CLI / LLM E2E tests (`28` in `live_*_constraints.rs` + `1` in `activity_status_parity.rs`) to `deploy_live_*` (`#[ignore = "deploy-tier"]`), replace silent `DOLGORAE_LIVE_SMOKE` early returns with fail-closed `assert!` panics across `live_enabled()`, `live_zcode_constraints.rs::is_live_child` (`L82-85`), the `3` smoke tests, and `activity_status_parity.rs:647`, update child `--exact` re-exec filter strings in `live_claude_constraints.rs:223` (adding `assert!(stdout.contains("1 passed"))`), `live_grok_constraints.rs:190`, and all **5 `is_live_child` callsites** in `live_zcode_constraints.rs` (`L253, L320, L399, L484, L612`), and align `live_{codex,claude,agy,grok}_constraints.rs` binary version & `qualified` assertions to `dolgorae_driver_runtime::is_version_qualified(ver, QUALIFIED_VERSIONS)`.
  4. Extend `tools/check_v2_guards.py` (with positive & negative unit tests in `tools/test_check_v2_guards.py`) with five mechanical checks:
     - **Static `#[ignore]` & zero-network layer check**: every `#[ignore]` test function across `crates/**` MUST start with `deploy_`, and `deploy_live_*` functions are permitted ONLY in E2E targets (`live_*_constraints.rs` and `activity_status_parity.rs`), never in `src/**` (`unit`) or `int` targets;
     - **Layer-level target partition check**: every `[lib]`, `[[bin]]`, and `tests/*.rs` target in `cargo metadata --no-deps` belongs to **exactly one architectural layer** (`unit`, `int`, or `e2e-system`, taking `E2E_SYSTEM_TESTS ∪ LIVE_E2E_TESTS` as the `e2e-system` target set) in `Makefile` with zero cross-layer overlap and zero omitted targets;
     - **Grouped-import-safe `dolgorae-core` `HOME` resolver check**: recursive comment-aware token scan forbidding `env::home_dir` (including `std::env::home_dir`), any `use` tree importing `home_dir` (including grouped `use std::env::{self, home_dir};`), any bare `home_dir(` call not preceded by `.` or `fn`, `var("HOME")`, `var_os("HOME")`, and `dirs::` in `crates/dolgorae-core/src/**/*.rs` non-`#[cfg(test)]` code while permitting `config.home_dir` and `home_dir: &Path` (verified by both `config.home_dir` positive and grouped-import negative unit tests);
     - **Precise `dolgorae-mcp` `AQUARIUM_CONTEXT` check**: recursive comment-aware token scan forbidding `AQUARIUM_CONTEXT` in `crates/dolgorae-mcp/src/**/*.rs` non-`#[cfg(test)]` code;
     - **Repository config hygiene check**: `/config.template.yaml` declares `schema: aquarium.repo-config/v1` and a non-empty `isolation_dir` key, and `.gitignore` ignores `/config.yaml`.
  5. Delete the 3 corresponding fragile source/config string-matching blocks from `crates/dolgorae-core/src/lib.rs:156`, `crates/dolgorae-mcp/tests/mcp_integration.rs:1064-1076`, and `crates/dolgorae-cli/tests/cli_e2e.rs:2931-2943`.
- **Verification Gate**:
  - `python3 -m unittest discover -s tools -p 'test_*.py' -v` passes all static-guard, `config.home_dir` positive-control, grouped-import `home_dir` negative-control, zero-network-layer, and layer-partition tests.
  - After `cargo test --workspace --no-run`, executing `make test-unit`, `make test-int`, `make test-e2e-system`, `make test-deploy-unit`, `make test-deploy-int`, and the non-live `deploy_*` command of `make test-deploy-e2e-system` all exit `0` with **`0` `Compiling` lines**, zero duplicate test execution, all 8 `dolgorae-core` integration suites running in `test-int`, and all `29` `deploy_live_*` E2E tests verified via `--ignored deploy_live_ --list` (and verified to fail closed when `DOLGORAE_LIVE_SMOKE` is unset).

### TASK-158: Implement Shared `dolgorae-spi` `test-support` Doubles (`FakeDriver` & `FaultStub`) and Short-Path Failure-Preserving `TestTempDir`

- **Depends on**: `TASK-157`.
- **Scope**:
  1. Add `[features]\ntest-support = []` and `[dev-dependencies]\ntokio = { workspace = true }` to `crates/dolgorae-spi/Cargo.toml` (zero self `dev-dependency`), wire `dolgorae-spi = { workspace = true, features = ["test-support"] }` under `[dev-dependencies]` of `crates/dolgorae-core/Cargo.toml` so `cargo test --workspace --lib --bins` automatically compiles and runs `dolgorae-spi::test_support` unit tests under the unified workspace feature graph, and implement provider-neutral `#[cfg(feature = "test-support")] pub mod test_support` in `crates/dolgorae-spi/src/test_support.rs` **starting with `#![cfg(feature = "test-support")]` on line 1** (`0` production lines counted by `check_v2_guards.py`, `0` `BANNED_TERM_PATTERNS` hits) providing stateful `FakeDriver`, `FakeSessionHandle`, event-driven state observers (eliminating fixed `sleep` waits), and `FaultStub` (`ADR-002` Decision 2).
  2. Implement Unix short-path (`/tmp/dgt-<label>-<pid>-<seq>`, keeping `<dir>/run/dolgorae.sock` strictly below macOS's `104`-byte `AF_UNIX` `SUN_LEN` limit) failure-only artifact-preserving `TestTempDir` (retaining `<temp>` on `std::thread::panicking()` or `DOLGORAE_TEST_KEEP_ARTIFACTS=1` and printing preserved artifact paths + log tails; cleaning up cleanly on pass).
- **Verification Gate**:
  - Both `make test-unit` (`cargo test --workspace --lib --bins`) and standalone `cargo test -p dolgorae-spi --lib --features test-support` compile and pass all `dolgorae-spi::test_support` `FakeDriver`, `FaultStub`, and `TestTempDir` (`< 104`-byte UDS bind + pass-cleanup vs. panic-retention) unit tests.
  - `python3 tools/check_v2_guards.py` passes with **`0` production lines** added to `dolgorae-spi` (`2,463` unchanged) and `0` banned-term or `test-support` containment violations.
  - `make test` passes.

### TASK-159: Open Narrow Production Testability Seams (Async CLI Exit-Code-Preserving I/O & `CliEnv` Seam, API `build_app_router`, and Targeted `test-support` Driver Timing Builders)

- **Depends on**: `TASK-157`.
- **Scope**:
  1. Introduce `CliEnv` and `pub(crate) async fn run_cli_with_io(...) -> i32` inside `crates/dolgorae-cli/src/{main.rs,commands.rs}` (keeping `dolgorae-cli` as its single existing `[[bin]]` crate with zero added Cargo test binaries, preserving terminal ANSI rendering via `clap_err.render().ansi()` when writing to a terminal, documenting `Command::Mcp` live stdio framing as delegated to `McpServer::run_stdio`, and strictly preserving exit codes `0` for success/`--help`/`--version`, `2` for `clap` parse/usage errors, and `1` for runtime validation/execution errors including unpaired `--instructions-*` and `mcp --mailbox-profile self-only` without `--scoped`).
  2. Expose `pub fn build_app_router(engine: Arc<CoreEngine>, heartbeat_interval: Duration) -> axum::Router` from `crates/dolgorae-api` while keeping `BoundUdsServer` and `LOCAL_PEERCRED` checks untouched.
  3. Add `[features]\ntest-support = []` and `[dev-dependencies]\ndriver-grok-acp = { path = ".", features = ["test-support"] }` to `crates/drivers/driver-grok-acp/Cargo.toml` (matching `driver-zcode-app/Cargo.toml`), and expose targeted `#[cfg(feature = "test-support")]` builder overrides following `ZcodeAppDriver::with_answer_limit` (with **zero** `probe()` cache and zero production runtime behavior change): `GrokAcpDriver::with_resume_retry_backoff` (`held_by_other_process` retry backoff) and `ZcodeAppDriver::with_close_limit` (`CLOSE_LIMIT` for `slow_close`), keeping `dolgorae-driver-runtime <= 1,998 / 2,000` production lines untouched.
  4. Partition multi-megabyte unit streaming/schema stress checks into `deploy_*` (`test-deploy-unit`, zero network) per Section 4.3 while keeping fast boundary unit checks in `test-unit`.
- **Verification Gate**:
  - Unit and integration tests prove: (a) `run_cli_with_io().await` runs cleanly inside `#[tokio::test]` against isolated `CliEnv` without touching `std::env` and preserves exit codes `0` (`--help`, `--version`, normal commands), `2` (unknown/missing `clap` flags), and `1` (unpaired `--instructions-*`, `mcp --mailbox-profile self-only` without `--scoped`, and UDS/execution errors), (b) `build_app_router` serves `/v2/health` in-process via `oneshot`, and (c) `GrokAcpDriver::with_resume_retry_backoff` and `ZcodeAppDriver::with_close_limit` compile cleanly under `cargo clippy --workspace --all-targets -- -D warnings` and exercise retry/close paths deterministically.
  - `python3 tools/check_v2_guards.py` passes (`dolgorae-driver-runtime <= 2,000`, Core Group `<= 22,000`, each `driver-* <= 5,000`).
  - `make test` and `make test-deploy-unit` pass.

### TASK-160: Migrate `dolgorae-core`, `dolgorae-api`, and `dolgorae-mcp` Tests to `FakeDriver`, Structured OpenAPI Router Verification, and `test-deploy-int` Heavy Tiering

- **Depends on**: `TASK-158` and `TASK-159`.
- **Scope**:
  1. Wire `dolgorae-spi = { workspace = true, features = ["test-support"] }` under `[dev-dependencies]` of `dolgorae-api` and `dolgorae-mcp` (alongside `dolgorae-core` wired in `TASK-158`).
  2. Replace duplicated bespoke `MockDriver` / one-off driver structs and unconditional-delete `TempDir` helpers across `dolgorae-core/tests/*.rs`, `dolgorae-api/tests/api_integration.rs`, and `dolgorae-mcp/tests/mcp_integration.rs` with `dolgorae_spi::test_support::{FakeDriver, FaultStub}` and short-path failure-preserving `TestTempDir`.
  3. Add `serde_yaml_ng.workspace = true` to `crates/dolgorae-api/Cargo.toml` `[dev-dependencies]` (reusing existing `tower.workspace = true` in `[dependencies]`) and replace the leading-space indentation OpenAPI parser in `crates/dolgorae-api/tests/api_integration.rs:4494-4569` with `serde_yaml_ng` AST parsing (`22` paths, `27` operations, unique `operationId`s, full local `$ref` resolution) paired with in-process `tower::ServiceExt::oneshot` probes against `dolgorae_api::build_app_router` verifying every declared `(path, method)` is wired.
  4. Replace fixed `tokio::time::sleep` pre-assertion waits (`api_integration.rs:718`, `mcp_integration.rs:416`, `core_engine_tests.rs`) with deterministic cursor/revision/channel synchronization, add behavioral `CoreConfig.home_dir` isolation verification for `dolgorae-core`, and tier `64 MiB+` / `8 MiB+` / `1.28 MiB` UDS lag saturation / multi-hop SQLite historical soak tests into `#[ignore = "deploy-tier"] fn deploy_*` (`test-deploy-int`, zero network) per Section 4.3 while keeping fast functional boundary checks in `test-int`.
- **Verification Gate**:
  - Zero bespoke `impl AgentDriver` duplicates remain in `api_integration.rs` or `mcp_integration.rs`.
  - OpenAPI contract test fails on synthetic unresolved `$ref` or unmounted `(path, method)` negative controls and passes against `docs/protocol/openapi-v2.yaml` + `build_app_router`.
  - `make test` and `make test-deploy-int` both pass with zero test overlap and zero network calls.

### TASK-161: Consolidate 5-Driver Test Suites (In-Memory `OnceLock` Fake ZCode Template, Retire 8 Redundant Stage-1 & `*_runtime_env` Binaries, Tier 6 Sabotage Subprocess Suites to `test-deploy-int`)

- **Depends on**: `TASK-158` and `TASK-159`.
- **Scope**:
  1. Wire `dolgorae-spi = { workspace = true, features = ["test-support"] }` under `[dev-dependencies]` of all **5 `driver-*` crates** (`driver-codex-app`, `driver-claude-wire`, `driver-agy-acp`, `driver-grok-acp`, `driver-zcode-app`) so standalone `cargo test -p driver-*` runs resolve `TestTempDir` cleanly.
  2. Execute every row of the **Section 4.4.1 Driver Suite Consolidation Matrix**: verify assertion-level parity for every `Deduplicate` row against its named shared conformance scenario, migrate every unique wire/constraint/env assertion into `<driver>_constraints.rs` (or `translate.rs` unit tests / `credential_safety.rs`), delete the 8 redundant test binaries (`codex_driver_integration.rs`, `fake_stdio.rs`, `acp_conformance.rs`, and the 5 `*_runtime_env.rs` files, reducing workspace `[[test]]` binaries from `37` to `29` and total test binaries from `48` to `40`), and update `DRIVER_INT_TESTS` in `Makefile` to the final target set.
  3. Tier all **6** per-driver sabotaged-subprocess negative-control functions (`deploy_{codex,agy,grok}_negative_control_violated_invariants_fail_conformance_suite`, `deploy_claude_negative_control_violated_invariants_fail_conformance_suite`, `deploy_claude_constraint_negative_controls_catch_violated_invariants`, and `deploy_zcode_negative_controls_fail_the_matching_scenario`) into `test-deploy-int` (zero network) per Section 4.3 while keeping all 18 positive conformance scenarios (`01`–`18`) on all 5 drivers in routine `test-int` (and all 14 in-memory conformance negative controls in `test-unit`).
  4. Refactor `run_seeded_env_subtest` (`crates/drivers/dolgorae-driver-runtime/src/conformance/mod.rs`) where feasible to avoid full test-binary subprocess re-execution, introduce in-memory `OnceLock<FakeZcodeTemplate>` (running `make_fake_install.py` once per binary into a deleted staging dir and materializing per-test copies into `TestTempDir` in pure Rust without any shared mutable bundle or extra env var), and apply `TASK-159` targeted fast timing builders + short-path failure-preserving `TestTempDir` across all 5 driver test suites (including `live_*_constraints.rs`).
- **Verification Gate**:
  - Every row in Section 4.4.1 is accounted for (`0` lost unique assertions; all `28` driver `deploy_live_*` E2E tests list cleanly under `test-deploy-e2e-system`).
  - `make_fake_install.py` runs at most once per test binary that uses ZCode fakes, decryption-helper and `zcode.cjs`-update tests pass against per-test materialized bundles, and passing runs leave `0` directories in `/tmp`.
  - Both `make test`, `make test-deploy-int`, and standalone `cargo test -p driver-grok-acp --tests` / `cargo test -p driver-zcode-app --tests` pass with zero network calls.

### TASK-162: Rebalance `dolgorae-cli` Pyramid (Async In-Process CLI Suite, `test-e2e-system`, and `test-deploy-e2e`), Harden `DaemonHarness` Diagnostics, and Execute Cold `test` + `test-deploy` Closeout Audit

- **Depends on**: `TASK-160` and `TASK-161`.
- **Scope**:
  1. Wire `dolgorae-spi = { workspace = true, features = ["test-support"] }` under `[dev-dependencies]` of `crates/dolgorae-cli/Cargo.toml` and execute every row of the **Section 4.4.2 `dolgorae-cli` Pyramid & `test-deploy` Rebalancing Matrix**: move CLI flag pairing, ambient `AQUARIUM_CONTEXT` merge/diagnostics, UTF-8/hex artifact pagination, human vs. `--json` outputs, and exit-code (`0`/`1`/`2`) checks in-process into `crates/dolgorae-cli/src/{main.rs,commands.rs}` `#[cfg(test)]` (`test-unit`, awaiting `run_cli_with_io` directly, zero network, zero added Cargo test binaries).
  2. Keep the 4 essential, lightweight full-binary cross-process system E2E tests in routine `make test-e2e` (`test-e2e-system` in `cli_e2e.rs`, including real-binary exit-code `0`/`1`/`2` verification: `--help`/`--version` -> `0`, unpaired `--instructions-*` -> `1`, unknown flag -> `2`), and tier `deploy_five_driver_denial_and_post_denial_schema_mismatch_matrix` into `make test-deploy-e2e` (`test-deploy-e2e-system`) alongside the `2` `activity_status_parity.rs` offline matrices and `29` `deploy_live_*` real provider CLI / LLM E2E tests moved in `TASK-157`.
  3. Harden both `cli_e2e.rs` and `activity_status_parity.rs` with shared `DaemonHarness` (background `stderr` draining to `daemon-stderr.log`, `/v2/health` readiness polling, short-path `/tmp` failure-preserving `TestTempDir`, and in-memory `OnceLock<FakeZcodeTemplate>` per-test materialization).
  4. Run cold whole-Epic validation executing **both `make test` (`test-prepare` -> `test-unit` -> `test-int` -> `test-e2e`) and authorized closeout `make test-deploy` (`test-deploy-unit` -> `test-deploy-int` -> `test-deploy-e2e`)** (recording each host provider CLI's observed `(version, qualified)` tuple in the closeout report, and reporting explicitly to Master per `AGENTS.md` Core Behavior §6 & Project-Specific Operating Rules if any host provider CLI binary/subscription login or live-account authorization is unavailable rather than silently skipping inside test code), audit zero prose-matching regressions, zero network calls in `unit` or `int`, zero process-global `env::set_var` / `set_current_dir` races in multi-threaded tests, zero cross-tier/cross-layer test duplication, and record passive before/after wall-clock reference observations against §1.1 (without any timing gate). Synchronize canonical docs (`AGENTS.md`, `docs/architecture/README.md`, `docs/roadmap/README.md`, `CHANGELOG.md` if applicable).
- **Verification Gate**:
  - `make test` (`test-prepare` -> `test-unit` -> `test-int` -> `test-e2e`) and closeout `make test-deploy` (`test-deploy-unit` -> `test-deploy-int` -> `test-deploy-e2e`) pass cleanly with `0` warnings, `0` `Compiling` lines across stages after `cargo test --workspace --no-run`, `0` duplicate test executions, and `0` network calls in `unit` or `int`.
  - Controlled panic negative test confirms `DaemonHarness` / `TestTempDir` preserves `state.db`, `daemon-stderr.log`, and `*.jsonl` wire logs on failure while passing runs leave `0` `/tmp` directories behind.
  - `python3 tools/check_v2_guards.py` passes all 11-crate dependency, banned-term, `#[ignore]` `deploy_*`/`deploy_live_*` layer-isolation, layer-level target-partition, static env-hygiene, and line-budget checks (`CORE GROUP <= 22,000`, `dolgorae-driver-runtime <= 2,000`, each `driver-* <= 5,000`).
