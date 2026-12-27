# Dolgorae v2 Roadmap

This file is the sole delivery-order and delivery-status authority for Dolgorae v2.
Historical v0.1.4 delivery records remain on branch `legacy/v0.1.4` (`b083146`).

## Identity

- Epic IDs match `EPIC-[0-9]{3,}` and Task IDs match `TASK-[0-9]{3,}`.
- Both sequences continue the v0.1.4 roadmap, which ended at `EPIC-024` and `TASK-098`. A number is never reused.
- An ID does not encode delivery order. The Delivery Order section and each `Depends on` line do.
- Lifecycle statuses are `PLANNED` and `COMPLETED`. An Epic becomes `COMPLETED` on its recorded Epic acceptance, not when its last Task completes.

The first v2 entries used a provisional ID scheme. Commits made before this
migration cite the earlier IDs in their `Aquarium-Epic` and `Aquarium-Task`
trailers:

| Current ID | Earlier ID |
| --- | --- |
| `EPIC-025` | `EPIC-V2-001` |
| `TASK-099` | `V2-T01` |
| `TASK-100` | `V2-T02` |
| `TASK-101` | `V2-T03` |
| `TASK-102` | `V2-T04` |
| `TASK-103` | `V2-VAL` |
| `EPIC-026` | `EPIC-V2-002` |
| `TASK-104` | `V2-GUL-01` |
| `EPIC-032` | `EPIC-V2-003` |
| `TASK-122` | `V2-ECO-01` |
| `TASK-132` | `V2-ECO-01`, Aquarium half |

## Delivery Order

1. `EPIC-025`, `EPIC-026`, and `EPIC-027` are `COMPLETED`.
2. `EPIC-027`, `EPIC-028`, `EPIC-034`, `EPIC-029`, and `EPIC-030` run in that order. Together they turn the three shipped drivers into one verified provider-neutral interface. Each new part of the contract is built on Codex first, then Agy, then Claude.
3. `EPIC-035` follows `EPIC-034`. It changes only core, the API, the MCP server, and the CLI, so it may run alongside `EPIC-029` and `EPIC-030`.
4. `EPIC-031` follows `EPIC-030`.
5. In `EPIC-032`, `TASK-122` follows `EPIC-030` and `EPIC-035` and does not wait for `EPIC-031`. `TASK-132` follows `EPIC-031`.
6. `EPIC-033` follows `EPIC-030` and the Gul release that reads the capability fields added by `TASK-110`.
7. `EPIC-036` is independent of the driver sequence. It runs alongside `EPIC-027`, which produces only documents, and completes before `EPIC-028` starts, so that the shared runtime port inherits a tested behavior. `EPIC-028` and `TASK-108` carry that dependency. Its store change therefore lands before `TASK-118` splits the store.
8. `EPIC-037` is optional. It follows `EPIC-036` and depends on no other Epic. Master decides whether and when it runs. Its store changes land either before `TASK-118` starts or after it completes.
9. `EPIC-038` follows `EPIC-031`. It adds the unified Grok Build CLI v2.0 driver (`driver-grok-acp`, superseding legacy `cursor-agent`) without modifying `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, or `dolgorae-mcp`.
10. `EPIC-039` follows `EPIC-038`. It adds the ZCode Protocol stdio app-server driver (`driver-zcode-app`, `driver_id = "zcode-app"`) targeting `zcode.cjs app-server --stdio` directly (without `herdr` or PTY scraping) without modifying `dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, or `dolgorae-mcp`.
11. `EPIC-040` follows `EPIC-039`. It delivers four 100% additive Phase 1 consumer-hardening improvements for Doksuri and Gul without bumping SQLite `SCHEMA_VERSION` (`8`), changing the default `~/.dolgorae` home, removing deprecated `DriverCapabilities` booleans (`EPIC-033`), or blocking `EPIC-032`, `EPIC-033`, or `EPIC-037`.
12. `EPIC-041` follows `EPIC-040`. It hardens production testability seams, builds the `ADR-002` shared `dolgorae-spi` `test-support` driver doubles, eliminates prose/indentation string-matching tests, establishes a zero-overlap two-tier test pipeline across `Makefile` and `.gaori/tester.yaml` (`make test` running sequential `test-prepare -> test-unit -> test-int -> test-e2e` [`test-e2e-system`] for routine development and `make test-deploy` running exclusive sequential `test-deploy-unit -> test-deploy-int -> test-deploy-e2e` [`test-deploy-e2e-system`] for Epic/Initiative closeout and Release QA, enforcing zero network/external communication in `unit` and `int` while placing heavy system matrices and real provider CLI/LLM E2E suites in `test-deploy-e2e`), and preserves failure diagnostics without altering any public CLI, UDS HTTP/SSE, MCP, or SQLite `SCHEMA_VERSION = 8` contract or introducing wall-clock timing gates.
13. `EPIC-042` follows `EPIC-041`. It delivers the Sync Window 1 (`M-04A`, target release `dolgorae v0.2.1`) Phase 1 P0 operational containment, ZCode diagnostics, content-hashed bundle-fingerprint `codesign` caching, `0.18.x` patch resilience, and smart async MCP attachment defaults without bumping SQLite `SCHEMA_VERSION` (`8`), changing the fixed `~/.dolgorae` default home, or removing the deprecated `DriverCapabilities` booleans (`EPIC-033`) or `expected_session_revision` (separately gated on released Gul stopping transmission of that field).

Sections below appear in delivery order, not in ID order, except optional
`EPIC-037` (which has no fixed slot and appears before the post-`EPIC-031`
driver-expansion Epics `EPIC-038` and `EPIC-039`).

Every session constraint that `EPIC-034` and `EPIC-035` add is opt-in. A session
that requests none of them behaves as it does today, so Gul needs no change.

There is one deliberate exception. Dolgorae supports subscription login only.
A driver removes API key variables from the provider's environment for every
session once it runs on the shared runtime: Codex from `TASK-109`, Agy from
`TASK-112`, and Claude from `TASK-115` (narrowed in `EPIC-042` / `TASK-163` so
each driver strips only its own provider authentication and endpoint override
variables plus `DOLGORAE_ACTOR_TOKEN` and inherited `AQUARIUM_CONTEXT`,
preserving unrelated provider API keys and developer runtime variables). A session whose provider reports
usage-billed authentication before creation returns fails at creation once the
driver reports the authentication mode: Codex from `TASK-124`, Agy from
`TASK-133`, and Claude from `TASK-134`; on Claude, re-checking `apiKeySource`
on its first-turn `system/init` event immediately fails the active turn with a
classified `auth` error, updates snapshot `auth_mode` to `usage_billed`, closes
the session, and refuses further turns if `usage_billed` is detected
post-creation.

`EPIC-036` changes one more thing for a session that requests nothing. From
`TASK-139`, every provider process spawn enforces the `AQUARIUM_CONTEXT`
environment rule (setting it when the session supplies a value and removing any
inherited value otherwise, including on session-less probes). In `TASK-114`,
`driver-agy-acp` also sets child `current_dir(&spec.workspace)` and canonicalizes
`FileChangeApproval` target paths so parent-CWD `AGENTS.md` files do not leak
and symlinked workspace roots match under `auto_approve_scoped` (preserving the
exact legacy argv and caller `cwd` in `session/new`).
Everything else in `EPIC-036` and `EPIC-037` is additive, so Gul needs no
change.

`EPIC-035` (`TASK-131`) also adds three defensive mailbox/session checks across
all sessions: a per-message body limit (`1 MiB` default) and separate mailbox
message count ceilings (`256` default for undelivered External Host messages and
`256` default per non-host `self`/`actor` `from_session_id` sender) returning
`413 PAYLOAD_TOO_LARGE` (`details.limit_kind`), rejecting External Host `POST
/v2/sessions/{id}/mailbox` requests where `from_session_id` equals `session_id`
(`400 BAD_REQUEST`), and rejecting unknown fields on `POST
/v2/sessions/{id}/resume` (`400 BAD_REQUEST`).
Other `EPIC-035` capabilities (`mailbox_tools`, inline instructions, turn records,
purge) remain opt-in or additive.

## EPIC-025: Dolgorae v2 Actor Core (Stage 1)

Status: `COMPLETED`

| Task ID | Scope | Status |
| --- | --- | --- |
| `TASK-099` | Clean-break reset, 8-crate Rust 2024 workspace, complete driver-only `dolgorae-spi`, canonical v2 docs & OpenAPI/MCP/driver contracts, hardened offline static guards & `Makefile` | `COMPLETED` |
| `TASK-100` | Tier-1 structured drivers (`driver-codex-app`, `driver-claude-wire`, `driver-agy-acp`), scoped MCP injection, PGID teardown, and per-driver fake-stdio integration test suites (`crates/drivers/*/tests/`; a shared conformance suite is planned in `TASK-111`) | `COMPLETED` |
| `TASK-101` | `dolgorae-core`: Role/Persona loader, SQLite WAL event log & mailbox, decimal u64 cursor/revision ledger, optimistic concurrency checks, 256 KiB / 64 MiB content-addressed artifact store, delegation depth/cycle enforcement, writer lease, and actor token issuance | `COMPLETED` |
| `TASK-102` | `dolgorae-api` (UDS HTTP/1.1 JSON + SSE, `LOCAL_PEERCRED`, `Last-Event-ID` replay, `refresh_required`, heartbeat), `dolgorae-mcp` (External Host + Scoped Actor Mode), and `dolgorae-cli` (`serve`, `mcp`, `driver list` and `driver doctor` with `drivers` alias, session/role commands) | `COMPLETED` |
| `TASK-103` | Cold end-to-end verification of Stage 1 across all 8 crates, static guards, mock-driver E2E tests, and bounded opt-in live CLI smoke verification | `COMPLETED` |

## EPIC-026: Gul v2 Consumer Migration (Stage 2)

Status: `COMPLETED`

| Task ID | Scope | Status |
| --- | --- | --- |
| `TASK-104` | Migrate Gul consumer from `legacy/v0.1.4` gRPC to Dolgorae v2 UDS HTTP/1.1 JSON + SSE (`Cursor`/`Revision`, `highest_cursor`, `refresh_required`, `409` optimistic concurrency, generic interaction cards) | `COMPLETED` |

> Note: Gul migrated to Dolgorae v2 in `TASK-104`; frozen v0.1.4 gRPC history remains preserved on branch `legacy/v0.1.4` (`b083146`).

## EPIC-027: Provider Characterization and Unified Driver Contract

Status: `COMPLETED`
Depends on: none.

Goal: Base the provider-neutral driver contract on the observed behavior of all
three CLIs. `EPIC-025` shipped `driver-codex-app`, `driver-claude-wire`, and
`driver-agy-acp`, but the opt-in live tests for `claude-wire` and `agy-acp`
assert only `probe()`, and their offline fakes encode assumptions that were
never compared with the real CLIs. This Epic produces documents and no
production code.

The contract also covers what an unattended consumer needs. Haeryong will run
wiki-manager sessions through its own Dolgorae daemon on all three providers,
and Master settled its requirements with the Haeryong team on 2026-11-29. Those
requirements are restated in the Tasks of this Epic, `EPIC-034`, and `EPIC-035`.

The detail in these three Tasks is planning input, because the documents that
will own it do not hold it yet. Each Task moves its detail into the owner
document, and its completed entry here keeps only a summary and a pointer.

### TASK-105: Characterize the Three Provider CLIs Against Live Binaries

Status: `COMPLETED`
Depends on: none.

Characterized `codex-cli 0.172.0`, `claude 2.1.332`, and `agy 1.5.20`
(re-observing the 2026-11-28 `agy 1.5.19` baseline on `1.5.20`) across all 20
protocol dimensions in isolated temporary workspaces, and recorded the
per-provider verified matrix (with explicit `observed`, `observed (partial)`,
and `unobserved` status) and offline fake discrepancies in
`docs/protocol/drivers-v2.md`. Account-disturbing failure states, Agy pure
API-key auth without an active OAuth login, and explicitly listed sub-items
remain marked `unobserved`.

### TASK-106: Record ADR-002 for the Driver Runtime, Contract, and Activity Status

Status: `COMPLETED`
Depends on: `TASK-105`.

Recorded `ADR-002` in `docs/architecture-decision-records/README.md`, amending
`ADR-001` Decisions 1, 3, and 5, refining all 2026-11-28 and 2026-11-29
accepted directions against the `TASK-105` matrix, settling all eight open
design items (`done` persistence, parent status during child delegation,
`dolgorae-driver-runtime` crate and guard rules, `test-support` placement for
the shared mock driver and conformance suite, milestone-based deprecation
removal conditions, child environment denylist plus `EPIC-036`
`AQUARIUM_CONTEXT` ownership, constraint/effective-setting wire shapes, and
updated line budgets), and documenting all five rejected alternatives.

### TASK-107: Specify the Driver Contract and Activity Status

Status: `COMPLETED`
Depends on: `TASK-106`.

Updated `docs/specs/README.md` (Section 4 and new Sections 11 through 14) with
all 21 externally observable driver contract, activity status, session
constraint, effective settings, and unattended-session specifications aligned
with `ADR-002` and `docs/protocol/drivers-v2.md`, naming the implementing
roadmap Tasks (`TASK-109` through `TASK-136`) for every unimplemented
requirement. Reconciled the six planning-time documentation inconsistencies and
the Section 4 dedicated home/socket rule across `docs/architecture/README.md`,
`AGENTS.md`, `docs/architecture-decision-records/README.md`, `docs/README.md`,
`README.md`, `skills/use-dolgorae/SKILL.md`,
`docs/deferred-feedback/README.md`, and `docs/roadmap/README.md`.

Epic acceptance: the verified matrix, `ADR-002`, and the specification agree
with one another; the draft contract has been sent to Haeryong and its review
is resolved; and Master accepts the result as the basis for `EPIC-028`.

## EPIC-036: Aquarium Correlation Context

Status: `COMPLETED`
Depends on: none.

Goal: Let other Aquarium tools record which Dolgorae session produced their
records, and let a caller attach its own references to a session. Gul is
becoming the single Aquarium frontend, and it links records across tools by
typed references of the form `aq:<tool>:<kind>:<native-id>`. Dolgorae stays
the agent execution runtime. It does not aggregate or proxy another tool's
data. At planning time the session and root session IDs reached only the
scoped `dolgorae mcp` entry, a provider process inherited the whole
environment of `dolgorae serve`, and sessions could be listed only by parent,
root, and status.

Master decided this scope on 2026-11-29 as part of the cross-tool Aquarium
cockpit direction, after Dolgorae reviewed Gul's proposal. The shared
interface text is the "Aquarium interface set v1" in the Gul repository
(`irootkernel/gul`), `docs/aquarium-interfaces/README.md`, at commit
`a53dd0f35e14e687559f7a7f0cc8e32e719ea712`. It owns the reference grammar, the
bounds, and the merge rule that the Tasks below apply, and its Appendix A
records Master's decisions by number. The bounds are 16 references per record,
256 bytes per reference, and 4 KiB for the serialized variable.

Gul's work that links records across tools starts only after this Epic and
the matching deliveries of Podway, Gaori, and Mulgae (D35).

An independent review of the registered cockpit plans followed on the same
day, and Master applied it to this registration (D31). A Task below lists the
gaps it settles as review items, each under its review ID. An item that
carries a question waits for Master's answer.

The detail in these Tasks is planning input until `TASK-137` moves it into the
owner documents. Master accepted these rules:

- Dolgorae defines two reference kinds, `aq:dolgorae:session:<session_id>` and `aq:dolgorae:root-session:<session_id>`. The second also names a session and means membership of that session's delegation tree. A root session carries both with the same ID. The exported context carries no parent reference, because the session snapshot already returns the parent, the root, and the depth.
- A session stores the references its caller supplied at creation as `context_refs`, up to the bound of sixteen. This replaces a separate free-form label. They do not change after creation.
- A provider process receives one variable, `AQUARIUM_CONTEXT`. It holds the session's own two references, followed by the stored references that are not Dolgorae's, in stored order. A stored Dolgorae reference, such as that of the session that launched this one, stays on the record and is not exported, so a reader always finds exactly one session and one root session.
- Dolgorae reserves two of the sixteen slots for the session's own references in the exported context only, never on the record. The export therefore carries at most fourteen other references. Any beyond the fourteenth stay on the record, are left out of the export, and produce one diagnostic (D10).
- Dolgorae sets or removes the variable each time it starts a provider process (D13). A value inherited from the daemon's environment never reaches a provider.
- `DOLGORAE_ACTOR_TOKEN` never enters a provider's environment, and Dolgorae adds no `DOLGORAE_*` variable there.
- Only the short-lived `dolgorae session start` command reads the variable from its own environment. `dolgorae serve` and `dolgorae mcp` never read it. A root session started through an MCP server carries references only when the caller passes explicit `context_refs` (D13), while a delegated child session may also inherit stored non-Dolgorae references from its parent record in SQLite (`ADR-003`).
- When explicit and ambient references meet, the explicit ones come first, the ambient ones follow, and duplicates are removed (D10). A malformed explicit reference, or more than sixteen explicit references, fails the request.
- An ambient value that cannot be parsed, or whose `v` is not `1`, is ignored as a whole. Otherwise each invalid ambient reference is dropped on its own, and so is each one beyond the bound. In every such case the command proceeds and reports one diagnostic (D25).
- References are attribution hints and grant nothing. Dolgorae checks the grammar and the bounds and does not resolve a reference. A reference never enters a digest, an idempotency key, or a prompt (D11).
- Dolgorae computes no Git reference (D12). It accepts `aq:git:*` references from a caller like any other, and the workspace filter stays a path filter on Dolgorae's own API.
- A session ID is an identifier and not a credential.
- Gul registers one Dolgorae instance (D14). A reference does not name the daemon instance, so a reference to a session of another instance stays unresolved.

If a provider does not pass the variable on to the commands it runs, report it
to Master when it is found.

### TASK-137: Specify the Correlation Context and Record ADR-003

Status: `COMPLETED`
Depends on: none.

Recorded `ADR-003` in `docs/architecture-decision-records/README.md`, updated
`docs/specs/README.md` (Section 4 session-ID non-secret/threat note and new
Section 15 Correlation Context with implementing and protocol-sync Task
mappings), and updated `docs/architecture/README.md` (Section 4 provider
environment and storage ownership, Section 5 cross-tool aggregation non-goal),
citing `irootkernel/gul`, `docs/aquarium-interfaces/README.md`, "Aquarium
interface set v1" (rev `1.0.0`), commit
`a53dd0f35e14e687559f7a7f0cc8e32e719ea712`. Settled all five open details and
review items (`R1-15`, `R1-26`, `R1-28`, `R3-17` with Master's strict D11
decision omitting `context_refs` from model-facing MCP tool results, `R3-18`,
and `R3-19`).

### TASK-138: Record Context References and Add the Session List Filters

Status: `COMPLETED`
Depends on: `TASK-137`.

Implemented `context_refs` grammar and bounds validation (`16` refs, `256` bytes
per ref, `4,096` raw UTF-8 bytes for ambient `AQUARIUM_CONTEXT` and
`Aquarium-Context` headers), HTTP body-plus-header pre-deduplication count
checks and merge (`R1-28`, `R3-18`), SQLite `SCHEMA_VERSION = 2` in-place
migration (`session_context_refs`, `idx_session_context_refs_ref`,
`idx_sessions_workspace`), delegated child inheritance of non-Dolgorae parent
references, `GET /v2/capabilities` discovery (`context_refs`), exact canonical
and deleted-workspace plus `context_ref` filters on `GET /v2/sessions` and
`dolgorae session list`, CLI-only `dolgorae session start` ambient
`AQUARIUM_CONTEXT` merge with single stderr diagnostics (`R1-26`, `D25`),
External Host MCP `dolgorae_session_start` input and strict D11 omission of
`context_refs` from all model-facing MCP `SessionSnapshot` results (`R3-17`),
and synchronized `docs/protocol/openapi-v2.yaml`, `docs/protocol/mcp-v2.md`,
`skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md`.

### TASK-139: Export the Context to Provider Processes

Status: `COMPLETED`
Depends on: `TASK-138`.

Added `#[serde(default)] env: BTreeMap<String, String>` to SPI `SessionSpec`
and `ResumeSpec` alongside `AQUARIUM_CONTEXT_ENV`, `ACTOR_TOKEN_ENV`, and
`sanitized_provider_env` in `dolgorae-spi`; implemented `compose_aquarium_context`
in `dolgorae-core` (own 2 references plus contiguous prefix of up to 14 stored
non-Dolgorae references within 4,096 UTF-8 bytes, with one `tracing::warn!`
diagnostic on omission) and wired it into `spec.env` and every
`McpServerInjection.env` on both session start and resume; applied minimal
set-or-remove spawn hygiene on `probe()`, `start_session()`, and
`resume_session()` across `driver-codex-app`, `driver-claude-wire`, and
`driver-agy-acp` within their 1,500-line production budgets; added core and
seeded-env per-driver tests (including real 3,775-byte `2 + 14` max and
synthetic 4,095/4,096/4,097-byte export-cap boundary vectors); and synchronized
`docs/protocol/drivers-v2.md` (including the R1-15 local-process vs model-API
boundary) and `CHANGELOG.md`.

### TASK-140: Verify Context Propagation

Status: `COMPLETED`
Depends on: `TASK-139`.

Added the isolated end-to-end test
`e2e_context_propagation_filters_probe_resume_and_mcp_injection` in
`crates/dolgorae-cli/tests/cli_e2e.rs` covering `dolgorae session start` with
ambient `AQUARIUM_CONTEXT` and explicit `--context-ref`, stored `context_refs`
and `workspace` / `context_ref` filters, `probe()` scrubbing across all three
drivers, fake-provider environment delivery on start and resume, and injected
MCP environment delivery. Completed Master-authorized isolated live observations directly against the
installed CLIs on 2026-11-30 for `codex-cli 0.172.0`, `claude 2.1.332`, and
`agy 1.5.20`, and recorded the results in `docs/protocol/drivers-v2.md`
Section 6 (`AQUARIUM_CONTEXT` reaches provider-run commands and stdio MCP
servers configured with an explicit `env` entry on all three CLIs;
`codex-cli 0.172.0` does not implicitly inherit `AQUARIUM_CONTEXT` into stdio
MCP servers configured without an explicit `env` entry, while `claude 2.1.332`
and `agy 1.5.20` inherit it).

Epic acceptance: a caller can attach references to a session and find
sessions by workspace or by reference; a command run by the provider sees the
session's own references and the caller's on each provider where the live
observation confirmed it; every provider that does not pass the variable on
has been reported to Master; and Gul needs no change to keep working.

## EPIC-028: Driver Foundation and Codex Reference Adapter

Status: `COMPLETED`
Depends on: `EPIC-027` and `EPIC-036`.

Goal: Build the shared driver runtime and make `driver-codex-app` the reference
adapter. At planning time the three drivers held 1,467, 1,424, and 1,432
production lines against a 1,500-line budget and duplicated about twenty
runtime patterns, so no driver had room to close its gaps.

### TASK-108: Add the Shared Driver Crate and Amend the Guards

Status: `COMPLETED`
Depends on: `EPIC-027` and `EPIC-036`.

Updated `docs/architecture/README.md` Sections 1 through 3 for the 9-crate
workspace (`dolgorae-driver-runtime` at `crates/drivers/dolgorae-driver-runtime/`,
omitting the `driver-` prefix), mechanical dependency and `test-support`
containment rules, and `ADR-002` Amendment 1 production line budgets (`<= 22,000`
Core group, `<= 1,500` `dolgorae-driver-runtime`, `<= 1,500` per `driver-*`).
Amended `tools/check_v2_guards.py` and `tools/test_check_v2_guards.py` to
enforce exact 9-crate membership, `dolgorae-driver-runtime` isolation and
`SPI_FORBIDDEN_EXTERNAL_DEPS`, `BANNED_TERM_PATTERNS` over
`dolgorae-driver-runtime` (and `test-support` code) with the exact
case-sensitive `CLAUDE_API_KEY` env-denylist exemption, non-dev `test-support`
feature bans, and `#[cfg(feature = "test-support")]` line-budget exclusion
while preserving the trailing `#[cfg(test)] mod` anti-evasion check. Added the
empty `dolgorae-driver-runtime` skeleton crate, registered it in the workspace
`Cargo.toml`, and aligned workspace descriptions in `AGENTS.md`, `README.md`,
and `skills/use-dolgorae/SKILL.md`.

### TASK-109: Extract the Shared Driver Runtime and Port Codex

Status: `COMPLETED`
Depends on: `TASK-108`.

Populated `dolgorae-driver-runtime` (`env`, `framing`, `rpc`, `process`,
`probe`) with denylist child-environment hygiene (stripping `OPENAI_API_KEY`,
`ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `CLAUDE_API_KEY`,
`DOLGORAE_ACTOR_TOKEN`, and inherited `AQUARIUM_CONTEXT`, while applying
sanitized session `AQUARIUM_CONTEXT` overrides), bounded NDJSON line framing,
monotonic JSON-RPC ID allocation and correlation with timeouts and RAII
cancellation cleanup, `PGID` process-group supervision with `RecordedExitProof`
(leader exit status/signal and `pgid_empty`) and a single shared `OnceLock`
background reaper thread (`DF-V2-001`), stderr tailing, and binary resolution
with version probing. Ported `driver-codex-app` to the five-module `ADR-002`
layout (`lib`, `launch`, `protocol`, `translate`, `session`, removing `wire.rs`)
on top of `dolgorae-driver-runtime`, absorbing the Codex portion of `DF-V2-003`
while leaving `driver-agy-acp`, `driver-claude-wire`, and the existing
`codex_driver_integration.rs` suite untouched. Added unit tests in
`dolgorae-driver-runtime` and integration tests in
`crates/drivers/driver-codex-app/tests/codex_runtime_env.rs` covering all five
API-key scrubs, `AQUARIUM_CONTEXT` set/remove across probe/start/resume, and
recorded close exit proofs; verified with `make test` and the opt-in live Codex
smoke test.

### TASK-110: Implement the Revised Driver Contract in the SPI and Core

Status: `COMPLETED`
Depends on: `TASK-109`.

Implemented the `TASK-107` SPI and Core contract additions in `dolgorae-spi`,
`dolgorae-core`, `dolgorae-api`, `dolgorae-cli`, `dolgorae-driver-runtime`, and
`driver-codex-app` while keeping minimal defaulted compile glue in unported
`driver-agy-acp` and `driver-claude-wire` within their 1,500-line production
budgets. Added `DriverFeatures` (including `workspace_file_deletion`,
`output_schema`, `model_scope`, `effort_scope`, `resume`,
`non_persistent_history`, `read_roots`, `web_tool_mode`,
`interactive_approval`, and `mcp_injection`), `SessionCapabilities`,
`DriverErrorKind` with `DriverError::Classified` and `native_code` preservation
(falling back to `provider_error_unknown` for unobserved codes),
`ExitProof` returned by `DriverSession::close()`, and `TurnAck.effort_applied` /
`TurnAccepted.effort_applied`, while retaining and marking the five stage-1
`DriverCapabilities` booleans deprecated with `deprecated_since = "0.2.1"`,
replacement paths, and the Gul release removal condition (`EPIC-033` /
`TASK-123`). Updated `CoreEngine` to gate `resume_session` with HTTP `501`
(`DRIVER_UNSUPPORTED`), report unapplied per-turn `effort` as
`effort_applied = false` on `TurnAccepted` and durable `turn_started` events
without failing or silently dropping the request, and log teardown `ExitProof`.
Brought `driver-codex-app` into conformance (structured capabilities, `codexErrorInfo`
and JSON-RPC error classification, `ExitProof` on `close()` awaiting shared
shutdown for concurrent callers, single-active-turn and failed-submission
guards, and emitting `TurnCompleted(Failed)` before `SessionClosed` on unexpected
EOF/exit). Synchronized `docs/specs/README.md`, `docs/protocol/openapi-v2.yaml`,
`docs/protocol/mcp-v2.md`, `docs/protocol/drivers-v2.md`, and `CHANGELOG.md`,
and verified with tolerant-reader SPI tests, Core engine/API tests, Codex
conformance integration tests, and full `make test`.

### TASK-111: Build the Shared Driver Conformance Suite

Status: `COMPLETED`
Depends on: `TASK-110`.

Added the provider-neutral shared driver conformance harness under
`dolgorae-driver-runtime` (`#[cfg(feature = "test-support")] pub mod conformance;`,
zero impact on production line budgets and zero banned terms) exposing
`ConformanceDriverFactory`, `run_seeded_env_subtest`, `make_env_inspector_wrapper`,
`run_all_base_scenarios`, and 10 structured `Result`-returning base scenarios
with bounded operation and drain timeouts covering probe/feature consistency
and unavailable binary probing, per-phase child-process environment hygiene and
`AQUARIUM_CONTEXT` forwarding across `probe`/`start_session`/`resume_session`,
streaming turns (`session_capabilities`, `output_schema`, `effort_applied`,
deltas, tool activity, `structured_output`, `Usage`), interrupt and subsequent-turn
usability, unexpected EOF/exit `TurnCompleted(Failed)`-before-`SessionClosed`
ordering, synchronous failed-submission reservation release, single-active-turn
enforcement, approval policies (`auto_deny`, `auto_approve_scoped`, `interactive`,
`ReadOnly` safety floor) with §11.2 #5 denial-completed reporting, §11.3 classified
errors and `native_code` preservation, and graceful teardown `ExitProof` with
grandchild reaping plus concurrent and idempotent `close()`. Added negative-control
unit tests in `dolgorae-driver-runtime` (`test-support`) covering all 10 scenarios,
wired `dolgorae-driver-runtime` (`features = ["test-support"]`) strictly under
`driver-codex-app` `[dev-dependencies]`, and verified `driver-codex-app/tests/conformance.rs`
(all 10 scenarios passing against `CodexDriver` + `fake_codex.py` plus Codex-level
sabotaged negative controls) and full `make test`.

Epic acceptance: `driver-codex-app` runs on the shared runtime within budget,
conforms to the revised contract, passes the shared suite, and passes its live
smoke test.

Completed through `TASK-108` (`a2c68a9`), `TASK-109` (`59eb27e`), `TASK-110` (`9ba98fe`), `TASK-111` (`5969e12`), and whole-Epic validation remediation (`aec8630`): verified full `make test` pass (`dolgorae-driver-runtime` `1,174 / 1,500`, `driver-codex-app` `1,494 / 1,500`, `CORE GROUP` `13,202 / 22,000`), 10-scenario shared conformance suite (`conformance.rs`), and opt-in live Codex smoke test (`live_codex_smoke_opt_in`).

## EPIC-034: Session Constraints and Effective Settings

Status: `COMPLETED`
Depends on: `EPIC-028`.

Goal: Let a caller state what a session may do and learn what was actually
applied. At planning time a session snapshot reported only the values Dolgorae
resolved, not what the provider confirmed. Provider sessions inherited the
user's own provider configuration, except that Claude sessions already left out
the user's MCP servers. Only Dolgorae's own scoped MCP server could be
injected, and every MCP tool call was denied under `auto_deny` and
`auto_approve_scoped`. This Epic adds the contract to the SPI, core, and API,
and meets it with `driver-codex-app` first.

If the Codex driver cannot meet a constraint once the settings are wired in,
report it to Master when it is found. The same applies to Agy in `EPIC-029` and
Claude in `EPIC-030`.

### TASK-118: Split the Core Store into Aggregate Modules

Status: `COMPLETED`
Depends on: `EPIC-028`.

Split `crates/dolgorae-core/src/store.rs` into 10 plain per-aggregate modules
under `crates/dolgorae-core/src/store/` (`mod.rs`, `sessions.rs`, `turns.rs`,
`events.rs`, `interactions.rs`, `mailbox.rs`, `artifacts.rs`, `leases.rs`,
`tokens.rs`, `helpers.rs`) without introducing traits and preserving the
existing public and crate API surface. Completed the remaining `DF-V2-004`
hardening (generation-guarded active-session rollback to `idle` on resume
failure, closing newly resumed driver handles on store-update failure, and
exact turn-placeholder matching/clearing across `complete_turn`,
`finalize_turn_start`, `fail_session_on_timeout`, and `PendingPlaceholderGuard`)
and `DF-V2-005` shared transaction helpers (`Store::with_tx`,
`Store::with_read_tx`, and `detach_active_session_tx` shared by startup
recovery, graceful shutdown detach, and failed-resume rollback). Verified all
existing `core_engine_tests.rs` tests pass unmodified, new unit and integration
tests (`store_hardening_tests.rs`) pass, and all workspace clippy, formatting,
and v2 line-budget guards pass.

### TASK-124: Add Session Constraints and the Effective Settings Report

Status: `COMPLETED`
Depends on: `TASK-118`.

Implemented the session constraint and evidence model in `dolgorae-spi`,
`dolgorae-driver-runtime`, `dolgorae-core`, `dolgorae-mcp`, and
`driver-codex-app`, with HTTP and MCP contract tests in `dolgorae-api` and
`dolgorae-mcp`. Session creation accepts optional `constraints` (`write_scope`,
`read_scope`, `network_access`, `non_persistent_history`, each `{value,
required}`). Contradictory `access` and `write_scope` values fail with
`400 BAD_REQUEST` on creation or resume, unenforceable `required: true`
constraints fail with `501 DRIVER_UNSUPPORTED`, and unenforceable optional
constraints proceed with `evidence: "unverified"` while keeping observed
values. `SessionSnapshot.effective_settings` reports all 11 settings with
evidence levels (`provider_reported`, `dolgorae_enforced`, `unverified`),
non-nullable `auth_mode`, a live session-wide `denied_interactions_count`
backed by an atomic, idempotent SQLite `v2 -> v3` migration with pre-v3
denial backfill (`SCHEMA_VERSION = 3`), and streaming SHA-256 `driver_binary`
identity from `dolgorae-driver-runtime`. Added empty `qualified_versions` lists
to `DriverCapabilities` on all three drivers, pre-creation and resume rejection
of `usage_billed` authentication (`500 INTERNAL_ERROR`,
`details.driver_error_kind = "auth"`), and `501 DRIVER_UNSUPPORTED` gating for
resuming persisted ephemeral sessions. Updated `driver-codex-app` to call
`account/read` before every `thread/start` and `thread/resume`, send
`config.sandbox_workspace_write` (`exclude_slash_tmp`, `exclude_tmpdir_env_var`,
`network_access`) and `ephemeral: true` when constrained while keeping
unconstrained `thread/start` parameters unchanged, and extract `sandbox` and
`thread.ephemeral` from provider responses. Synchronized
`docs/protocol/openapi-v2.yaml`, `docs/protocol/drivers-v2.md`,
`docs/protocol/mcp-v2.md`, `docs/specs/README.md`, and `CHANGELOG.md`, and
verified with SPI, runtime, core, API, MCP, and Codex tests plus `make test`.

### TASK-125: Add Tool Surface Control and Configuration Isolation

Status: `COMPLETED`
Depends on: `TASK-124`.

Added `tool_surface` (`native_tools` group `none`, `workspace_files`, or `full`
plus `allowed_mcp_servers`), two-group `config_isolation`, and `web_search`
constraints and effective settings reports across `dolgorae-spi`,
`dolgorae-core`, `dolgorae-api`, `dolgorae-mcp` (`dolgorae_session_start`), and
`driver-codex-app` while preserving SQLite `SCHEMA_VERSION = 3` compatibility
for existing rows. Enforced Group 1 only (user hooks, plugin/connector tools,
user MCP servers) on `config_isolation: { value: true, required: true }` while
reporting Group 2 (loaded `instructionSources`, memory, remaining skills)
independently, and implemented three-way `web_search` decoupling so an
unremovable `web_search` tool does not downgrade `tool_surface` or
`network_access` when `web_search: { value: false, required: false }`. Applied
`ADR-002` Amendment 4 (`dolgorae-driver-runtime <= 2,000`, each `driver-* <=
2,200`, keeping `dolgorae-spi` pure), wired per-thread `features`,
`agents.enabled`, `apps._default`, `web_search`, and `mcp_servers` overrides
(backed by `mcpServerStatus/list` and best-effort `skills/list` only when
constrained) on `thread/start` and `thread/resume`, kept unconstrained
parameters unchanged, excluded Dolgorae's internal `"dolgorae"` mailbox server
from `allowed_mcp_servers` filtering without downgrading `tool_surface` for
caller-declared MCP attachments, and failed closed to `unverified` on MCP
listing RPC errors or 16-page truncation or `native_tools: none` under
`workspace_write`. Synchronized
`docs/protocol/openapi-v2.yaml`, `docs/protocol/drivers-v2.md`,
`docs/protocol/mcp-v2.md`, `docs/specs/README.md`, `docs/architecture/README.md`,
`docs/architecture-decision-records/README.md`, `skills/use-dolgorae/SKILL.md`,
and `CHANGELOG.md`, and verified with SPI, runtime, core, API, MCP, guard, and
Codex fake tests plus `make test`.

### TASK-126: Accept Caller-Supplied MCP Servers and the Allow Rule

Status: `COMPLETED`
Depends on: `TASK-124`.

Accepted launch-time caller-supplied stdio `mcp_servers` on HTTP
`POST /v2/sessions` and External Host MCP `dolgorae_session_start` via
`McpServerInjection` (`#[serde(deny_unknown_fields)]`, redacted `Debug` masking
`env` values, `400 BAD_REQUEST` on invalid/duplicate/reserved `"dolgorae"`
entries, `403 FORBIDDEN_SCOPE` for scoped actors, and `501 DRIVER_UNSUPPORTED`
when injection or pre-turn attachment fails), while keeping `env` values out of
CLI `argv`, SQLite tables (`SCHEMA_VERSION = 3` unchanged), events, `tracing`
logs, artifacts, and `SessionSnapshot`. Added `AttachedMcpServer` (`name`,
`attached`, `tool_count`, `runs_outside_provider_sandbox`),
`EffectiveSettings.mcp_servers`, `McpAllowEnforcer` on
`ApprovalBehaviorValue.mcp_allow_enforcer`, and pure SPI `allow`-rule helpers
(`mcp_allow_rule_servers`, `is_mcp_allow_rule_match`,
`evaluate_interaction_with_mcp_allow`). Wired `driver-codex-app` to set
`"enabled": true` on caller entries (preserving unconstrained `"dolgorae"`
parity), verify caller MCP attachment and tool counts after `thread/start` and
`thread/resume` via paginated `mcpServerStatus/list` (`threadId`), fail closed
with child cleanup on attach failure, map missing wire `serverName` to `""` to
prevent false-positive `allow` matches, answer approval-only allowed caller and
`"dolgorae"` MCP requests silently without emitting interactions (`mcp_allow_enforcer:
"dolgorae"`), and close the `TASK-125` follow-ups (unparseable `webSearch` ->
`unverified`, `INTERNAL_MAILBOX_MCP_SERVER` constant reuse, non-classified
`skills/list` error propagation, spec allowlist wording, `ADR-003` line-budget
reference, and wire/mid-page/resume tests). Synchronized
`docs/protocol/openapi-v2.yaml`, `docs/protocol/mcp-v2.md`,
`docs/protocol/drivers-v2.md`, `docs/specs/README.md`,
`docs/architecture-decision-records/README.md`, `skills/use-dolgorae/SKILL.md`,
and `CHANGELOG.md`, and verified with SPI, core, API, MCP, guard, and Codex
fake tests plus `make test`.

### TASK-135: Attach Read-Only Roots

Status: `COMPLETED`
Depends on: `TASK-124`.

Added `SessionConstraints.read_roots` (`Option<Constraint<Vec<String>>>`),
`EffectiveSettings.read_roots` (`EffectiveSetting<Vec<String>>`,
`#[serde(default)]` preserving SQLite `SCHEMA_VERSION = 3` compatibility), and
pure SPI `enforce_read_roots` evaluation in `validate_session_constraints`
(keeping `dolgorae-spi` free of filesystem I/O and preserving
`ProviderReported([])` on empty requests). Wired `dolgorae-core` to validate,
canonicalize, and deduplicate requested directories before driver spawn
(`400 BAD_REQUEST` on empty/whitespace, missing, or non-directory entries;
`403 FORBIDDEN_SCOPE` when a scoped actor escapes its bound workspace, including
via symlinks), enforce a pre-spawn `501 DRIVER_UNSUPPORTED` gate on both
session creation and resume when `features.read_roots == Some(false)` and
`required: true`, and report `dolgorae_enforced([])` when omitted or empty.
Updated MCP `dolgorae_session_start` schema (`items.pattern: ".*\\S.*"`) and
`driver-codex-app` (where `codex-cli 0.172.0` exposes no native read-only root
parameter on `thread/start` or `thread/resume`, failing `required: true` with
`DriverError::Unsupported` and child cleanup, proceeding with `unverified`
`read_roots` and `read_scope` on `required: false`, and keeping wire parameters
unchanged), and cleaned up the `TASK-126` URL-elicitation branch and
approval-only wording nits. Synchronized `docs/protocol/openapi-v2.yaml`,
`docs/protocol/mcp-v2.md`, `docs/protocol/drivers-v2.md`,
`docs/specs/README.md`, `skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md`, and
verified with SPI, core, API, MCP, guard, OpenAPI `$ref`, and Codex fake tests
plus `make test`.

### TASK-136: Extend the Tool Activity Record

Status: `COMPLETED`
Depends on: `TASK-126`.

Extended `NormalizedEvent::ToolActivity` (and `KnownNormalizedEvent::ToolActivity`)
in `dolgorae-spi` with additive tolerant-reader types (`ToolActivityOutcome`,
`DeniedToolRequest`, `ToolActivityDetails`) and defaulted fields (`mcp_server`,
`paths_read`, `paths_written`, `query`, `urls`, `outcome`, `timestamp`,
`denied`) while keeping all existing fields and `NormalizedEvent::tool_activity`
unchanged. Updated `dolgorae-core` to persist all extended fields on durable
`tool_activity` events (preserving SQLite `SCHEMA_VERSION = 3`, deriving
`outcome`, stamping RFC 3339 `timestamp` from `created_at` when omitted, and
keeping `ToolActivityStatus::Delta` ephemeral as `tool_delta`) and to append a
durable denied `tool_activity` event (`outcome: "denied"`, non-secret `denied`
request summary, atomic revision and cursor stamps, no user answers, MCP
secrets, file diffs, or raw unsupported payloads) on driver auto-denials and
external-host denials, including the concurrent resolution race branch. Updated
`driver-codex-app` (`translate.rs`) to populate `commandExecution`
`commandActions` (`paths_read`, `query`), `fileChange` `paths_written`
(including `move_path`), `mcpToolCall` `mcp_server`, `webSearch` (`search`,
`openPage`, `findInPage`, and deduplicated `urls`), `imageView`, and `declined`
items. Synchronized `docs/protocol/openapi-v2.yaml`,
`docs/protocol/drivers-v2.md`, `docs/specs/README.md`, and `CHANGELOG.md`, and
verified with SPI tolerant-reader, Core durable read/write/web/MCP/legacy/denied,
Codex fake, guard, OpenAPI `$ref`, and `make test` runs.

### TASK-127: Extend Conformance to Constraints and Verify Codex Live

Status: `COMPLETED`
Depends on: `TASK-125`, `TASK-135`, and `TASK-136`.

Extended `dolgorae-driver-runtime` (`#[cfg(feature = "test-support")] pub mod
conformance`) with `ConstraintConformanceFactory`, 8 provider-neutral
constraint conformance scenarios (`11`–`18`), and matching mock and Codex-level
negative-control tests covering effective settings and binary identity parity,
subscription-only auth, write/network/ephemeral constraints and `required` vs
optional handling, tool surface, two-group config isolation, three-way
`web_search` decoupling, `read_roots`, caller MCP attachment + silent `allow` +
secret redaction, extended `ToolActivity`, and the unattended workspace-editing
contract (`driver-codex-app/tests/conformance.rs`). Added isolated opt-in live
verification tests (`crates/drivers/driver-codex-app/tests/live_codex_constraints.rs`,
gated by `DOLGORAE_LIVE_SMOKE=1`) and verified `driver-codex-app` against live
`codex-cli 0.172.0`: aligned ambient user MCP discovery to `config/read` (with
`-32601` fallback filtering out `pluginId`/`httpOrigin` entries that otherwise
cause `invalid transport` errors on `thread/start`), disabled `plugins`/`apps`
on restricted `tool_surface`, normalized `initialize.userAgent` to match
`probe()` (`"codex-cli 0.172.0"`) so `driver_binary.qualified` matches with or
without prior `probe()`, verified `functions.exec` runs in an isolated V8
runtime with only mediated host handles (keeping `tool_surface` enforced while
external MCP side effects stay on `mcp_servers`), verified `read-only` and
`workspace-write` allow prompt-free reads outside the workspace and in `/tmp`
while blocking outside/`/tmp` writes and network access (reporting `read_scope`
and `read_roots` truthfully as unsupported/`unverified`), confirmed direct
arbitrary-URL fetching via `webSearch` `openPage` (`WebToolMode::SearchAndFetch`),
completed an unattended workspace-editing session creating and modifying files
with shell off, zero caller round trips, and native `output_schema` JSON,
documented remaining unobserved items as residual risks in
`docs/protocol/drivers-v2.md`, registered `"0.172.0"` in `QUALIFIED_VERSIONS`,
tightened `is_valid_rfc3339` in `dolgorae-core` to require `T`/`t`, and
synchronized `docs/specs/README.md`, `skills/use-dolgorae/SKILL.md`, and
`CHANGELOG.md`.

Epic acceptance: a caller can request constraints, isolation, a tool surface,
read roots, and its own MCP servers on `codex-app`; the effective settings
report matches what an authorized live run observed; and every constraint the
driver cannot meet has been reported to Master.

## EPIC-029: Agy Adapter Verification and Gap Closure

Status: `COMPLETED`
Depends on: `EPIC-034`.

Goal: Bring `driver-agy-acp` onto the shared runtime, close its contract gaps,
and verify it against the real CLI.

### TASK-112: Port the Agy Driver to the Shared Runtime

Status: `COMPLETED`
Depends on: `EPIC-034`.

Ported `driver-agy-acp` onto `dolgorae-driver-runtime` in the five-module
`ADR-002` layout (`lib`, `launch`, `protocol`, `translate`, `session`),
preserving Stage-1 ACP conformance behavior and keeping `tests/acp_conformance.rs`
and `tests/fake_agy_acp.py` unmodified while adopting shared `read_jsonrpc_stream`
framing, `StderrTail` diagnostics, `Unavailable` spawn error mapping, and `dolgorae-driver-runtime` primitives: `resolve_binary` /
`probe_version` with cached CLI version, `ChildEnvPolicy` denylist child
environment hygiene (stripping `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`,
`GEMINI_API_KEY`, `GOOGLE_API_KEY`, `CLAUDE_API_KEY`, `DOLGORAE_ACTOR_TOKEN`,
and inherited `AQUARIUM_CONTEXT` across `probe`, `start_session`, and
`resume_session`), bounded NDJSON framing via `read_jsonrpc_stream` /
`SharedNdjsonWriter`, `RpcCorrelator`, `StderrTail`, `SupervisedProcess`
(`close()` awaiting serialized `session/close` and shared `PGID` shutdown to
return real `ExitProof` for concurrent and idempotent callers, and `Drop`
delegating teardown to the single shared `OnceLock` reaper thread for the Agy
portion of `DF-V2-001`), and streaming SHA-256 `driver_binary` identity in
`effective_settings()` (with `QUALIFIED_VERSIONS` empty until `TASK-114`).
Absorbed the Agy portion of `DF-V2-003` well within the 2,200-line production
budget (`1,319 / 2,200` lines), added `crates/drivers/driver-agy-acp/tests/agy_runtime_env.rs`,
synchronized `docs/protocol/drivers-v2.md` and `CHANGELOG.md`, and verified
against the full repository gate (`make test`, covering `test-prepare`,
`test-unit`, `test-int`, and `test-e2e`, with `driver-agy-acp` passing 4 unit
tests, 12 unmodified `acp_conformance` tests with opt-in `live_agy_acp_smoke`
ignored, and 3 `agy_runtime_env` tests).

### TASK-113: Conform the Agy Driver to the Base Contract

Status: `COMPLETED`
Depends on: `TASK-112`.

Aligned `crates/drivers/driver-agy-acp/tests/fake_agy_acp.py` with live `agy 1.5.20`
`TASK-105` observations in default prompt-driven mode (`agy 1.5.20-fake`,
`Antigravity ACP Server`, dual camelCase/snake_case `agentCapabilities`,
`session/new` `models`/`modes`/`configOptions`/`_meta.antigravity.tier`,
first-prompt `available_commands_update`/`session_info_update`/`usage_update`
timing, stateful `session/set_model`/`set_mode`/`set_config_option`, 2-option
`allow`/`deny` permissions ending immediately with `stopReason: "end_turn"` and
no `agent_message_chunk`, and `1.5.20` `usage` payloads) while preserving all
explicit synthetic scenarios for `acp_conformance.rs`, `agy_runtime_env.rs`,
and defensive unstreamed/error coverage. Populated structured `DriverFeatures`
in `probe()` (keeping `QUALIFIED_VERSIONS` empty until `TASK-114`) and dynamic
per-session `DriverSession::session_capabilities()` (`resume: Some(true|false)`
from `agentCapabilities.sessionCapabilities.resume`, `models`, `modes`,
`effort_scope`, and `default_effort`). Hardened `session/cancel` interrupt and
prompt completion so remaining pending permissions are replied `cancelled` with
`InteractionResolved(None)` strictly before `TurnCompleted`, tracked and
restored persistent `thought_level` effort across turns when omitted or changed
(degrading per-turn `input.effort` cleanly to `Some(false)` on unadvertised
options or `-32601`/`-32602` errors and silent clamps without failing the turn),
classified JSON-RPC and streaming error frames into `DriverErrorKind` preserving
`native_code` with `provider_error_unknown` fallback, gated `TurnStarted` on
confirmed `session/prompt` stdin write completion plus an `80 ms` synchronous
rejection window (dropping unfinished turn reservations safely and closing
written open turns with `TurnCompleted(Failed)` strictly before `SessionClosed`
on EOF), extracted defensive unstreamed final answers returned on
`session/prompt` responses (or non-chunk `agent_message` updates, excluding
thought blocks) into `AssistantMessage` (with live `1.5.24` confirmation
scheduled in `TASK-114`), and verified denied zero-output turns complete as
`TurnTerminalStatus::Completed`. Wired `crates/drivers/driver-agy-acp/tests/conformance.rs`
against the shared `dolgorae-driver-runtime` base conformance suite, keeping
production code within budget (`1,986 / 2,200` lines), synchronized
`docs/protocol/drivers-v2.md` and `CHANGELOG.md`, and verified against full
`make test` (`test-prepare`, `test-unit`, `test-int`, `test-e2e`;
`driver-agy-acp` passing 11 unit, 12 `acp_conformance` + 1 ignored live smoke,
3 `agy_runtime_env`, and 7 `conformance` covering 10 base scenarios, 4 negative
controls, and 5 `TASK-113` tests).

### TASK-133: Meet the Session Constraint Contract on Agy

Status: `COMPLETED`
Depends on: `TASK-113`.

Implemented the `EPIC-034` session constraint contract in `driver-agy-acp`
while preserving exact unconstrained legacy parity (identical
`["acp", "--stdio", "--process-per-session"]` argv, `session/new` /
`session/resume` parameters, and default mode under `WorkspaceWrite` with zero
caller round trips under `auto_approve_scoped`). Wired `--gemini-dir <0700-dir>
--include-default-customizations=false` configuration isolation (intended to
close `DF-V2-002`, RAII-cleaned on `close()`, `Drop`, spawn failure,
cancellation, and handshake error, while reporting both Group 1 and Group 2
honestly as `unverified` until `TASK-114` live-confirms `DF-V2-002` and whether
hooks/connectors outside `--gemini-dir` can still load), mapped
`_meta.antigravity.tier` / `authMode` to all four `AuthMode` values before
`start_session` / `resume_session` returns (failing immediately on any
`usage_billed` signal with `DriverErrorKind::Auth`, reporting
`unknown`/`unverified` on missing or conflicting signals, and stripping
`GOOGLE_GENAI_USE_VERTEXAI` across `probe()`, `start_session()`, and
`resume_session()`), wired `--sandbox` when `write_scope` or
`network_access: false` is requested, enforced restricted `tool_surface` (`none`
denying all non-MCP native prompts and `workspace_files` denying `execute`) in
`decide_permission` across all approval policies, and truthfully reported
`write_scope`,
`read_scope`, `network_access`, `non_persistent_history`, `config_isolation`,
and `tool_surface` (listing unprompted `read` under `none`, `search_web`, and
`invoke_subagent`) as
`unverified` (`required: true` -> `DriverError::Unsupported`; `required: false`
-> `unverified`). Enforced `web_search` reporting (`provider_reported(true)`)
and three-way decoupling (`web_search: { value: false, required: false }`
degrades only `web_search`), wired `read_roots` (`--add-dir <dir>` and
driver-side `FileChangeApproval` hard-denial across all approval policies
including symlink, `..`, non-existent, and dangling-symlink paths, plus
read-allow inside `read_roots` under `auto_approve_scoped`, while advertising
`DriverFeatures.read_roots = Some(false)` and reporting non-empty `read_roots` as
`{ value: null, evidence: "unverified" }` until `TASK-114` live-verifies
`invoke_subagent` and `--sandbox` confinement of `/tmp` and `$TMPDIR`),
implemented provider-sourced caller MCP support
(`supports_caller_mcp_attach_verification() == false`, keeping
`CoreEngine` caller-MCP verification failing closed pre-spawn with `501
DRIVER_UNSUPPORTED` until `TASK-114` live verification, while wiring `mcpServers`
reporting, non-lifecycle RPC attach error mapping, and silent `allow_once`
bypass for declared and internal mailbox MCP calls that ignores
model-controlled `rawInput`/`args` and does not bypass distinct undeclared
ambient MCPs — noting the flat `mcp_<server>_<tool>` prefix collision residual
documented in `specs` §13.6 and `drivers-v2.md` §3 until `TASK-114` — or
form/URL elicitations; live verification of whether `invoke_subagent` can
bypass write/shell/network boundaries and whether `--sandbox` confines `/tmp`
and `$TMPDIR` is explicitly deferred to `TASK-114`), and populated extended
`ToolActivity` (`paths_read` including
ACP `content[].path`, `paths_written` including `move_path`, `mcp_server`,
`search_web` `query` with empty `urls`, `declined` -> `Outcome::Denied` +
`DeniedToolRequest`, and `failed` -> `Outcome::Failed`). Also folded in
follow-ups from `TASK-113` (shared `PendingInteractionTable` adoption, awaiting
`write_done` before turn-scoped events, holding `emit_mu` in
`answer_interaction` with `InteractionResolved(None)` on reply failure,
documenting the best-effort `SUBMIT_ACCEPT_WINDOW` window, asserting wire
`cancelled` frames on completion drain, and checking first-prompt
`usage_update`). Extended `dolgorae-driver-runtime` with provider-neutral
path/MCP/table helpers (including dangling-symlink resolution in
`canonicalize_longest_ancestor`) and capability-parameterized constraint
conformance scenarios (`11`–`18`) plus negative controls for unverified
branches, aligned `tests/fake_agy_acp.py`, added `tests/agy_constraints.rs`,
kept budgets within limits (`driver-agy-acp = 2,196 / 2,200`,
`dolgorae-driver-runtime = 1,864 / 2,000`), synchronized `docs/protocol/drivers-v2.md`,
`docs/architecture-decision-records/README.md`, and `CHANGELOG.md`, and verified
against full `make test` (`test-prepare`, `test-unit`, `test-int`, and
`test-e2e`, with `driver-agy-acp` passing 16 unit, 12 `acp_conformance` + 1
ignored live smoke, 10 `agy_constraints`, 3 `agy_runtime_env`, and 8
`conformance` covering 10 base + 8 constraint scenarios and 8 negative
controls, `dolgorae-driver-runtime --features test-support` passing 44 unit,
and `driver-codex-app` passing all offline unit/integration/conformance suites).

### TASK-114: Verify the Agy Driver Against the Live CLI

Status: `COMPLETED`
Depends on: `TASK-133`.

Completed authorized live verification of `driver-agy-acp` against installed
`agy 1.5.25` using isolated temporary workspaces (under `std::env::temp_dir()`
and `/private/var/tmp` in `live_agy_03`) and RAII `/tmp` probes without
touching `~/.dolgorae` or editing user configuration/credential files in
`~/.gemini` (non-isolated sessions still persist provider-managed conversation
history because `agy 1.5.25` has no non-persistent mode). Extended
`live_agy_acp_smoke` (`tests/acp_conformance.rs`) across `probe()`, turn,
interactive `FileChangeApproval`, `interrupt_turn()`
(`TurnTerminalStatus::Interrupted`), `close()`, and `resume_session()` recalling
turn-1 state, and added `tests/live_agy_constraints.rs` (5 opt-in live tests
`live_agy_01`–`live_agy_05`). Calibrated `driver-agy-acp` (`2,194 / 2,200`
production lines; `dolgorae-driver-runtime` `1,983 / 2,000` with shared
`canonicalize_interaction_paths`, `absolutize_relative_binary`, `PrivateTempDir`,
`resolve_abs_cwd`, `build_turn_prompt_text`, and `format_schema_guidance`) and
`fake_agy_acp.py` to live `1.5.25` findings: registered
`QUALIFIED_VERSIONS = &["1.5.25"]`, removed the false `"agy "` prefix from
`initialize.agentInfo.version` so `driver_binary.version` matches `"1.5.25"`
with and without `probe()`, added `cmd.current_dir(&spec.workspace)` (and
absolutized multi-component relative binary overrides in `resolve_binary` /
`with_binary`, with spawn `cwd` context in `spawn_process_group`) to prevent
daemon-CWD `AGENTS.md` leakage, canonicalized `shared.workspace`, `--add-dir`
arguments, and `FileChangeApproval` target paths via
`canonicalize_longest_ancestor` / `canonicalize_interaction_paths` (while
preserving caller `cwd` in `session/new`, and preserving fallback `MOVE_KEYS` /
fail-closed blank `move` destinations) so macOS symlinked workspaces (`/var ->
/private/var`) auto-approve in-workspace edits under `auto_approve_scoped` with
zero caller round trips (verified live in `live_agy_04` alongside strict raw
prompt-validated `output_schema` JSON with exact keys), classified ACP
`-32000: Authentication required` (excluding MCP errors) as
`DriverErrorKind::Auth`, and added single-retry unisolated fallback for
`config_isolation: { value: true, required: false }` on `-32000` `Auth`
(removing the temp dir and reporting Group 1 & Group 2 all-`false`/`unverified`,
while keeping `required: true` strictly fail-closed). Verified live boundaries
and recorded remaining `DF-V2-002` residuals in active `DF-V2-008`
(`docs/deferred-feedback/README.md`): `ReadOnly` enforces
`session/set_mode("default")` + driver-side `FileChangeApproval` hard-deny
(blocking `write_file` even when workspace `.agents/hooks.json` `PreToolUse`
returns `{"decision":"allow"}`); direct CLI probes confirmed `--gemini-dir
<tmp> --include-default-customizations=false` + `current_dir` excludes
`~/.gemini/config/` (rules, skills, plugins, ambient MCPs, user `hooks.json`)
under Keychain sign-in, while workspace-local `.agents/hooks.json` still runs,
`--include-default-customizations=false` alone does not exclude
`~/.gemini/config/`, file-backed
`~/.gemini/antigravity-cli/antigravity-oauth-token` fails `-32000` (`Auth`)
under `--gemini-dir <tmp>`, and real saved user permission grants ("Always
Allow") under `--gemini-dir` remain unverified (`DF-V2-008`); `--sandbox`
blocks outside-`$TMPDIR` and `read_roots` shell writes (and default-mode
workspace shell writes) yet permits `/tmp` and `$TMPDIR` shell writes and
user-setting-dependent network egress; `invoke_subagent` starts unprompted
while child `write_file`, `run_command`, and outside-workspace `read_file`
calls each propagate to parent ACP `session/request_permission` and fail when
denied (subagent network egress remains `unobserved`); `session/new` still
silently accepts nonexistent MCP binaries without attach status and emits flat
`mcp_<server>_<tool>` without structured server metadata, so
`supports_caller_mcp_attach_verification()` remains `false` and `write_scope`,
`read_scope`, `read_roots`, `network_access`, `non_persistent_history`,
`config_isolation`, and `tool_surface` stay honestly `unverified`. Synchronized
`docs/specs/README.md`, `docs/protocol/drivers-v2.md`,
`docs/architecture-decision-records/README.md`,
`docs/deferred-feedback/README.md`, `CHANGELOG.md`, and
`skills/use-dolgorae/SKILL.md`.

Verification: authorized opt-in live re-run (`DOLGORAE_LIVE_SMOKE=1 cargo test
-p driver-agy-acp -- --ignored --test-threads=1`: all 6 live tests passed —
`live_agy_acp_smoke` and `live_agy_01`–`live_agy_05`) and full `make test`
passed.

Epic acceptance: `driver-agy-acp` passes the shared suite and an authorized
live run; its `read_only` enforcement level is reported truthfully; its
effective settings report matches what the live run observed; and every
constraint it cannot meet has been reported to Master.

Whole-epic validation (`038c86ab..b4a75d6`): completed cold validation and
remediated cross-task path, auth-mode, top-level JSON-RPC `-32000`, live
binary-version precedence, echoed-setting truthfulness, and MCP secret-leak
conformance controls (`b4a75d6`), verified with full `make test` exit `0`
(`driver-agy-acp = 2,195 / 2,200`, `dolgorae-driver-runtime = 1,993 / 2,000`,
`CORE GROUP = 15,597 / 22,000`), authorized `agy 1.5.25` live runs, the
maintained cross-provider constraint and `unverified` support matrix in
`docs/protocol/drivers-v2.md` §4.0, and residual tracking in `DF-V2-008`.

## EPIC-030: Claude Adapter Verification and Gap Closure

Status: `COMPLETED`
Depends on: `EPIC-029`.

Goal: Bring `driver-claude-wire` onto the shared runtime, close its contract
gaps, and verify it against the real CLI.

### TASK-115: Port the Claude Driver to the Shared Runtime

Status: `COMPLETED`
Depends on: `EPIC-029`.

Ported `driver-claude-wire` onto `dolgorae-driver-runtime` in the five-module
`ADR-002` layout (`lib`, `launch`, `protocol`, `translate`, `session`; deleted
`src/wire.rs`), preserving Stage-1 `stream-json` behavior and keeping
`tests/fake_stdio.rs` and `tests/fake_claude.py` unmodified while adopting
shared runtime primitives: `resolve_binary` / `absolutize_relative_binary` /
`probe_version` (caching probed CLI versions and falling back to `probe_version`
when `start_session` or `resume_session` runs without prior `probe()`),
`ChildEnvPolicy` child environment hygiene (stripping `OPENAI_API_KEY`,
`ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `CLAUDE_API_KEY`,
`DOLGORAE_ACTOR_TOKEN`, and inherited `AQUARIUM_CONTEXT` across `probe`,
`start_session`, and `resume_session` while applying sanitized session
`AQUARIUM_CONTEXT`), private `0700` `--mcp-config` directories via
`create_private_temp_dir` / `PrivateTempDir`, bounded NDJSON framing via
`NdjsonReader` (`DEFAULT_MAX_LINE_BYTES`) and `SharedNdjsonWriter`, `StderrTail`
diagnostics, `SupervisedProcess` (`close()` awaiting shared `PGID` shutdown to
return real `ExitProof` for concurrent and idempotent callers, and non-blocking
`Drop` delegating teardown to the single shared `OnceLock` reaper thread for
the Claude portion of `DF-V2-001`), and streaming SHA-256 `driver_binary`
identity in `effective_settings()` (with `QUALIFIED_VERSIONS` empty until
`TASK-117`). Absorbed the Claude portion of `DF-V2-003` well within the
2,200-line production budget (`1,356 / 2,200` lines), added
`crates/drivers/driver-claude-wire/tests/claude_runtime_env.rs`, synchronized
`docs/protocol/drivers-v2.md` and `CHANGELOG.md`, and verified against the full
repository gate (`make test`, covering `test-prepare`, `test-unit`, `test-int`,
and `test-e2e`, with `driver-claude-wire` passing 3 unit tests, 12 unmodified
`fake_stdio` tests with opt-in `live_claude_smoke_opt_in` ignored, and 3
`claude_runtime_env` tests).

### TASK-116: Conform the Claude Driver to the Base Contract

Status: `COMPLETED`
Depends on: `TASK-115`.

Aligned `crates/drivers/driver-claude-wire/tests/fake_claude.py` with `TASK-105`
live `claude 2.1.332` observations (strict argv validation rejecting unknown
flags and `-p --output-format stream-json` without `--verbose`, `--mcp-config` /
`--strict-mcp-config` parsing, default `init_mode = "on_first_turn"` with
per-turn `system/init` re-emission and realistic fields, `can_use_tool`
`request_id` and mandatory dict `updatedInput` validation with denial-completed
explanations, `stop_reason` and `--json-schema`-gated `structured_output`,
`result(subtype: "error_during_execution", is_error: true, result: null)` on
interrupt while staying usable, `set_model`/`set_permission_mode`/`mcp_status`/
`auth status --json`, deterministic base conformance triggers, and all 5
preserved synthetic scenarios while keeping all 12 `fake_stdio.rs` tests green).
Conformed `driver-claude-wire` and `dolgorae-core` to the base driver contract:
structured `DriverFeatures` (`OutputSchemaSupport::NativeSessionOnly`,
session-scoped model/effort, `WebToolMode::SearchOnly`) and `SessionCapabilities`,
Section 9 `output_schema_override` enforcement across both `dolgorae-core`
(`400 BAD_REQUEST` on bound-session conflict before turn reservation; Core
`validate_json_schema` on unbound sessions) and `driver-claude-wire`
(`DriverError::InvalidConfig` on conflict; `build_turn_prompt_text` guidance on
unbound sessions; no duplicate guidance on identical override), non-failing
per-turn effort reporting (`effort_applied: Some(false)`), extended interaction
kinds (`CommandApproval`, canonicalized `FileChangeApproval`, `McpElicitation`,
`UserQuestion`, `PermissionRequest`), §11.2 single-active-turn,
failed-submission (`TurnStarted` gated on delivery and synchronous rejection),
process-exit and fatal framing error ordering (`TurnCompleted(Failed)` strictly
before `SessionClosed`), interrupt (`error_during_execution` mapped to
`Interrupted` only when interrupted), pre-init EOF `DriverError::ProcessExited`
classification with `stderr_tail`, and §11.3 `DriverErrorKind` classification
preserving `native_code`. Added `crates/drivers/driver-claude-wire/tests/conformance.rs`
passing all 10 shared `dolgorae-driver-runtime` base conformance scenarios, 4
negative controls, and dedicated `TASK-116` tests, plus Core truth-table tests
in `crates/dolgorae-core/tests/core_engine_tests.rs`, while keeping
`driver-claude-wire` at `1,794 / 2,200` production lines and
`dolgorae-driver-runtime` unchanged at `1,993 / 2,000`. Synchronized
`docs/protocol/drivers-v2.md`, `skills/use-dolgorae/SKILL.md`, and
`CHANGELOG.md`.

### TASK-134: Meet the Session Constraint Contract on Claude

Status: `COMPLETED`
Depends on: `TASK-116`.

Implemented the `EPIC-034` session constraint contract in `driver-claude-wire`
and added post-creation `effective_settings` snapshot persistence in
`dolgorae-core`:

- **Billing/cloud env scrubbing & two-phase `usage_billed` enforcement**:
  defined `CLAUDE_ENV_DENYLIST` (`ANTHROPIC_AUTH_TOKEN`,
  `CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX`,
  `CLAUDE_CODE_USE_FOUNDRY`) scrubbed alongside the five shared API-key
  variables across `probe()`, `claude auth status --json`, `start_session()`,
  and `resume_session()`. Added pre-creation `claude auth status --json`
  parsing (failing closed via `enforce_required_auth` on `usage_billed`;
  reporting `unknown`/`unverified` when unavailable or unrecognized), and
  re-checking `system/init` `apiKeySource` post-creation to update live
  `effective_settings.auth_mode = UsageBilled`, refuse further `send_turn`,
  emit `Error(Auth)` → `TurnCompleted(Failed)` → `SessionClosed`, and persist
  live `effective_settings` updates in `dolgorae-core` on `Error(Auth)`,
  `TurnCompleted`, `SessionClosed`, and `close_session`
  (`Store::update_session_effective_settings`, `drain_driver_events`, and
  `close_session`, with integration test coverage and `SCHEMA_VERSION = 3`
  unchanged).
- **Unconstrained parity & constrained flag mapping**: preserved legacy Stage-1
  launch argv when `constraints == SessionConstraints::default()` and no MCP
  servers are declared; wired `--restricted`, `--setting-sources ""`,
  `--no-session-persistence` (`session_capabilities.resume = Some(false)`),
  `--add-dir` per canonicalized `read_roots` entry, comma-separated `--tools`,
  comma-separated `--allowedTools mcp__<server>__*`, and `--disallowedTools`.
  Hard-denied `FileChangeApproval` writes targeting `read_roots` across all
  approval policies (`Interactive`, `AutoDeny`, `AutoApproveScoped`), reported
  unobserved pre-live `config_isolation` Group 1/Group 2 sub-fields honestly as
  `unverified`, applied 3-way `web_search` decoupling, and validated all
  constraints before session creation/resume returns.
- **Caller `mcp_servers` verification & extended `ToolActivity`**: flipped
  `supports_caller_mcp_attach_verification() -> true`, added pre-turn
  `control_request` `mcp_status` verification via
  `verify_attached_mcps_from_value` (failing closed with child teardown and
  temp-dir cleanup on failure) plus `--allowedTools` provider `allow`
  (`mcp_allow_enforcer: Provider`) and silent driver fallback (never bypassing
  undeclared ambient MCPs or form/URL elicitations). Extended `ToolActivity`
  with `mcp_server`, `paths_read`, `paths_written`, `query`, deduplicated
  `urls`, and `outcome: Denied` (with `denied: Some(...)`) vs `Failed`
  (`denied: None`).
- **Conformance & line budgets**: implemented shared constraint conformance
  scenarios `11`–`18` and negative controls in `tests/conformance.rs`, extended
  `tests/fake_claude.py`, and added `tests/claude_constraints.rs`. Kept
  `driver-claude-wire` at `2,190 / 2,200` production lines (10 lines headroom
  for `TASK-117`), `dolgorae-driver-runtime` unchanged at `1,993 / 2,000`, and
  `CORE GROUP TOTAL` at `15,797 / 22,000`. Synchronized
  `docs/protocol/drivers-v2.md`, `docs/protocol/mcp-v2.md`,
  `docs/architecture-decision-records/README.md`,
  `skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md`.

### TASK-117: Verify the Claude Driver Against the Live CLI

Status: `COMPLETED`
Depends on: `TASK-134`.

Verified `driver-claude-wire` end-to-end against installed live `claude 2.1.337`
in isolated temporary workspaces under `DOLGORAE_LIVE_SMOKE=1` (6/6 live tests
passing serially: extended `live_claude_smoke_opt_in` covering `probe()`, turn
1 interactive `can_use_tool` `FileChangeApproval` with `updatedInput`, turn 2
`interrupt_turn()` + post-interrupt usability, `close()` real `ExitProof` with
`PgidEmptyStatus::Empty`, and `resume_session()` token recall; plus
`tests/live_claude_constraints.rs` `live_claude_01`–`live_claude_05` covering
with/without-`probe()` binary identity parity, poisoned billing-env scrubbing,
`--no-session-persistence` resume rejection, `--restricted` workspace vs
outside/`/tmp` confinement, `--setting-sources ""` + `--strict-mcp-config` +
`CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` Group 1 & Group 2 isolation, `read_roots`
prompt-free `Read` + driver-side `FileChangeApproval` write denial, unattended
workspace editing with native `output_schema`, pre-turn `mcp_status` polling +
provider-enforced `--allowedTools mcp__live_echo__*` silent allow under
`AutoDeny` + nonexistent MCP binary `Unsupported` failure, and `WebSearch`
`PermissionRequest` + `query` + deduplicated `urls` with `WebFetch` absent).
Calibrated `driver-claude-wire` for live `2.1.337` behavior: added bounded
pre-turn `mcp_status` polling past initial `"pending"` status, promoted
`config_isolation.group_1` to `dolgorae_enforced` with post-turn `system/init`
leak reconciliation (after proving live removal of hooks, user MCPs,
user/marketplace plugins, and hosted `claude.ai` connectors), passed
`CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` when isolated while keeping
`config_isolation.group_2` honestly `unverified` (no protocol-level
instruction/memory confirmation), scoped `claude auth status --json` cwd to the
private `0700` temp dir without workspace settings when isolated/restricted so
workspace `apiKeyHelper` does
not false-fail isolated OAuth sessions while remaining caught on unconstrained
sessions, registered `QUALIFIED_VERSIONS = &["2.1.339"]` (promoted from
`2.1.337` after authorized `2.1.339` re-verification), aligned
`tests/fake_claude.py` (`"2.1.339-fake"`, `FAKE_CLAUDE_MCP_PENDING_POLLS`,
`FAKE_CLAUDE_LEAK_PLUGIN`, `disable_auto_memory`), flipped
`supports_config_isolation_g1: true` in `tests/conformance.rs`, extended
`dolgorae-core` `Store::update_session_effective_settings` to persist post-turn
`config_isolation.group_1` leak downgrades, kept `driver-claude-wire` at
`2,199 / 2,200` production lines and `dolgorae-driver-runtime` unchanged at
`1,993 / 2,000`, and synchronized `docs/protocol/drivers-v2.md` (§2, §4.0
three-provider matrix, §4.2, §5.2, §7),
`docs/architecture-decision-records/README.md`, `docs/specs/README.md`,
`skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md`.

Epic acceptance: `driver-claude-wire` passes the shared suite and an authorized
live run with verified launch arguments; its effective settings report matches
what the live run observed; and every constraint it cannot meet has been
reported to Master.

Whole-Epic validation (`c7d7ce0..988773b`): verified across all four member
Tasks (`e3434f5` `TASK-115`, `c2a1645` `TASK-116`, `110f586` `TASK-134`,
`988773b` `TASK-117`) by direct cross-Task seam audit, continuous
Epic Evaluator assessment (0 findings), fresh Herdr `claude-opus-5-5 --effort high`
whole-Epic technical review (`APPROVE`, 0 Critical/High/Medium), full 4-layer
`make test` exit `0` (`driver-claude-wire = 2,199 / 2,200`,
`dolgorae-driver-runtime = 1,993 / 2,000`, `CORE GROUP TOTAL = 15,803 / 22,000`),
and authorized `claude 2.1.339` live verification (`6/6` opt-in driver tests
passing plus full-stack isolated `dolgorae serve` / CLI / `dolgorae mcp` manual
E2E covering constrained unattended workspace editing with `read_roots` and
native `output_schema`, Section 9 override rejection, interactive CLI approval +
daemon SIGTERM restart + SQLite `resume` token recall, ephemeral resume
`DRIVER_UNSUPPORTED`, `ADR-003 D11` `context_refs` boundary, and caller MCP
silent allow under `auto_deny`), completing the three-provider constraint and
`unverified` support matrix in `docs/protocol/drivers-v2.md` §4.0 with
`QUALIFIED_VERSIONS = ["2.1.339"]`.

## EPIC-035: Unattended Session Records

Status: `COMPLETED`
Depends on: `EPIC-034`.

Goal: Give a consumer that runs sessions without a person watching what it
needs from core, the API, the MCP server, and the CLI: a record of each turn, removal of
a finished session, proof that the provider process is gone, instructions
supplied inline, and a mailbox that can carry notes into the first turn. No
Task here changes a driver crate, so this Epic may run alongside `EPIC-029` and
`EPIC-030`.

### TASK-128: Expose Turn Records

Status: `COMPLETED`
Depends on: `EPIC-034`.

Expose status-only turn records through the API, MCP, and CLI in single and
list form (omitting assistant output bodies). A record carries the stored
status, timestamps, and error, and adds the count of interactions denied during
the turn. Derive in core the status that `TASK-107` specifies for a turn that
ended because a request was denied, ensuring denial-ended derivation
(`completed_after_denial` / `DENIED_INTERACTION`) takes precedence over
missing-output core `output_schema` validation failure only when no final
assistant answer was produced; whenever a completed turn produces a final
assistant answer (including after an earlier denied interaction), core runs
schema validation and records `OUTPUT_SCHEMA_MISMATCH` on the turn record on
failure (while reporting `output_schema` `"evidence": "dolgorae_enforced"` and
`native_enforcement: false` on the session snapshot's effective settings).
Synchronize `docs/protocol/openapi-v2.yaml` and `docs/protocol/mcp-v2.md`.

Delivered: Added `TurnRecordStatus`, status-only `TurnRecord`, and
`TurnListResponse` with SQLite `v3 -> v4` migration (`error_code`,
`error_details_json`, `delivered_mailbox_message_ids_json`), atomic completion
derivation (`completed_after_denial` / `DENIED_INTERACTION` vs
`OUTPUT_SCHEMA_MISMATCH` while preserving explicit `interrupted`/`failed`
statuses), resolved `output_schema_support` reporting on `effective_settings`,
HTTP `GET /v2/sessions/{session_id}/turns` and
`GET /v2/sessions/{session_id}/turns/{turn_id}`, External Host MCP
`dolgorae_turn_list` and `dolgorae_turn_get`, CLI `session turns` and
`session turn-get`, synchronized OpenAPI/MCP/skill docs, and core/API/MCP/CLI
tests.

Verification: core, API, MCP, and CLI tests cover single/list status-only turn
records (omitting prompt and assistant bodies), per-turn denied counts,
denial-ended derivation (`completed_after_denial` / `DENIED_INTERACTION`) under
core `output_schema` validation, `OUTPUT_SCHEMA_MISMATCH` failures (including
post-denial non-matching answers across core, API, MCP, and CLI),
`PromptValidated`/`Unknown` session schema forwarding, and snapshot
`effective_settings.output_schema` evidence; all existing responses keep every
current field.

### TASK-129: Add Session Purge and Report Exit Proof

Status: `COMPLETED`
Depends on: `EPIC-034`.

Add a purge operation that removes a `closed` or `failed` session's records,
events, mailbox messages, and unshared artifacts, returning an explicit purge
confirmation payload (and `404 NOT_FOUND` if already purged). Persist
`exit_proof` on the closed/failed `SessionSnapshot` (`GET /v2/sessions/{id}`)
until purge as well as returning it from `close`: the leader's exit and an
empty process group as separate values, and `unknown` for escaped descendants
and for sessions recovered after a daemon restart.
Synchronize `docs/protocol/openapi-v2.yaml` and `docs/protocol/mcp-v2.md`.

Delivered: Added persisted `exit_proof` on `SessionSnapshot` (omitted while
`active`/`idle`, persisted across graceful close, unexpected driver exit,
submission timeout, recovered `idle` close, and idempotent re-close; cleared on
resume; included on `session_closed` events), `PurgeSessionResponse`, SQLite
`v4 -> v5` migration (`sessions.exit_proof_json` backfill and
`session_artifacts` ownership table/index with backfill from events, turns,
mailbox messages, and `artifact_scopes`), `ArtifactStore::remove_blob`,
`CoreEngine::purge_session` (rejecting scoped actors with `403`, active/idle or
parent-with-unpurged-children sessions with `409`, and missing/already-purged
sessions with `404`, deleting unshared artifact rows/blobs while preserving
shared artifacts), HTTP `POST /v2/sessions/{session_id}/purge`, External Host
MCP `dolgorae_session_purge`, CLI `session purge` plus human-readable
`exit_proof` formatting, synchronized OpenAPI/MCP/skill docs, and
core/API/MCP/CLI tests.

Verification: core tests cover full purge cleanup (events, turns, interactions,
mailbox, tokens, context refs, unshared blobs), shared-artifact preservation
and later reclamation, `403`/`404`/`409` rejection cases (including unpurged
children), persisted `exit_proof` across `Code`/`Signal`/unknown/crash/timeout/
idempotent-close/recovery/resume, and idempotent SQLite `v4 -> v5` migration;
API, MCP, and CLI tests cover HTTP `POST /v2/sessions/{id}/purge`, External Host
`dolgorae_session_purge`, scoped-actor exclusion, and `dolgorae session purge` /
`exit_proof` output.

### TASK-130: Accept Inline Instructions

Status: `COMPLETED`
Depends on: `EPIC-034`.

Accept an instruction text with a name at session creation, in place of a role
file lookup. Return its SHA-256 in the session snapshot. Role files keep
working as they do today. Synchronize `docs/protocol/openapi-v2.yaml` and
`docs/protocol/mcp-v2.md`.

Delivered: Added `InlineInstructions { name, text }` (`#[serde(deny_unknown_fields)]`)
to `CreateSessionRequest`, additive `instruction_name` and `instruction_sha256`
on `SessionSnapshot`, `parse_inline_instructions` validation (`[a-zA-Z0-9_-]+`,
non-empty trimmed text, `<= 64 KiB`, raw UTF-8 SHA-256), atomic idempotent
SQLite `v5 -> v6` migration (`sessions.instruction_name` with backfill from
`sessions.role`), `CoreEngine::create_session` mutual-exclusion (`400
BAD_REQUEST` on `role` + `inline_instructions` or missing `driver`),
`SessionSpec`/`ResumeSpec` delivery and ancestor delegation cycle enforcement
across role and inline instruction names, HTTP `POST /v2/sessions` and External
Host MCP `dolgorae_session_start` exposure, CLI `session start
--instructions-name` / `--instructions-text` (paired-flag validation) plus
human-readable snapshot formatting, synchronized OpenAPI/MCP/driver/spec/skill
docs, and core/API/MCP/CLI tests.

Verification: core tests cover inline instruction start, resume, and restart
persistence (`SessionSpec`/`ResumeSpec` delivery + `instruction_name` + exact
raw SHA-256 without role-file lookup), role-file and plain session
regressions, `400 BAD_REQUEST` rejections (`role` + `inline_instructions`,
unknown fields, invalid names, empty/whitespace and `> 64 KiB` text, missing
`driver`), `409 DELEGATION_CYCLE` across inline/role ancestor combinations, and
idempotent SQLite `v5 -> v6` migration; API, MCP, and CLI tests cover HTTP
`POST /v2/sessions`, External Host `dolgorae_session_start`, and paired vs.
unpaired `--instructions-name`/`--instructions-text` flags and human output.

### TASK-131: Reinforce the Mailbox for Notes

Status: `COMPLETED`
Depends on: `TASK-128`.

Add a `kind` to each mailbox message and a sender attribution that separates
host-posted messages from the session's own. Deliver the messages that are
pending at the first turn together with that turn's input, framed by kind, and
list the delivered message IDs in the turn record. Make the mailbox tools an
opt-in profile for a root session that does not allow delegation, so it can
run with none or with tools that reach only its own mailbox. A delegated child
and a root session that allows delegation keep the scoped tools they have
today, on creation and on resume. A request that allows delegation and asks
for no mailbox tools is rejected. Report mailbox output availability in the effective settings. Enforce
count and size limits with a tool error. The `allow` rule from `TASK-126` lets
the mailbox tools run under any approval policy. Synchronize
`docs/protocol/openapi-v2.yaml` and `docs/protocol/mcp-v2.md`.

Delivered: `MailboxMessageKind` (`message`, `note`, `instruction`, `result`,
`alert`), `MailboxSenderKind` (`host`, `self`, `actor`), `MailboxToolProfile`
(`none`, `self_only`, `full`), and `SessionEffectiveSettings` (adding
`mailbox_output_available` to `SessionSnapshot.effective_settings` without
changing SPI or drivers) in `dolgorae-core`; SQLite `SCHEMA_VERSION = 7` with
idempotent `v6 -> v7` migration (`sessions.mailbox_tool_profile`,
`mailbox_messages.kind`, `sender_kind`, `delivered_in_turn_id`); atomic
first-turn pending-mailbox claim, kind-framed preamble delivery (including
spilled bodies), `TurnRecord.delivered_mailbox_message_ids` persistence,
atomic rollback only on un-interrupted synchronous non-timeout `send_turn`
failure, and `at-most-once` reservation-window claim preservation across
timeout, concurrent close/fail, daemon shutdown/detach, and resume; opt-in
`mailbox_tools` profile enforcement on start and resume with `SelfOnly`
defense-in-depth (`403 FORBIDDEN_SCOPE` across non-mailbox operations and
cross-session mailbox access), `400 BAD_REQUEST` on disallowed combinations,
and `501 DRIVER_UNSUPPORTED` when driver MCP injection or configured
`mcp_bin_path` is unavailable; per-message byte ceiling and pending-host /
per-non-host-sender count ceilings returning `413 PAYLOAD_TOO_LARGE` with
`details.limit_kind` (with count pre-check before spill and authoritative
in-transaction count check + `artifact_scopes` grant); MCP `--mailbox-profile
self-only` (exposing only `actor_mailbox_send` and `actor_mailbox_read`),
`mailbox_tools` on `dolgorae_session_start`, and `kind` on mailbox send tools;
CLI `--mailbox-tools`, `--kind`, `--mailbox-profile`, and human-readable
`mailbox_output_available` output; and synchronized `docs/specs/README.md`,
`docs/protocol/openapi-v2.yaml`, `docs/protocol/mcp-v2.md`,
`docs/protocol/drivers-v2.md`, `docs/deferred-feedback/README.md`,
`skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md`.

Verification: core, API, MCP, and CLI tests cover first-turn delivery (including
spilled bodies, injection-proof framing escapes, synchronous `send_turn`
rollback, post-`send_turn` timeout, concurrent close/fail, EOF-plus-sync-error,
and shutdown/detach `at-most-once` preservation, and turn-2 isolation), framing
across every message `kind` and `sender_kind` attribution,
`delivered_mailbox_message_ids`, every `mailbox_tools` profile (`none`,
`self_only`, `full` on delegating roots and delegated children) with verified
Core-injected `SessionSpec`/`ResumeSpec` `mcp_servers` args across core, API,
and MCP (plus HTTP resume in core and API), `501 DRIVER_UNSUPPORTED` when MCP
injection or `mcp_bin_path` is missing, rejected combinations (`400
BAD_REQUEST`), `SelfOnly` `403` defense-in-depth, idempotent SQLite `v6 -> v7`
migration, `413` byte and count ceilings (including separate host-pending vs
per-sender non-host quotas, post-Turn-1 bounded host ceiling, pre-spill check
before granting artifact scopes, and MCP `isError: true` propagation), `self_only`
inline `tok:<cursor>` pagination and oversized single-entry truncation in MCP,
CLI `--mailbox-tools` / `--kind` / `--mailbox-profile` flags and both
`claude-wire` denial-ended no-output and `agy-acp` post-denial mismatch in CLI
E2E, `TASK-126` `allow` compatibility under `auto_deny`, and the whole-epic
`EPIC-035` unattended `auto_deny` E2E scenario (inline instructions without a
role file, pre-posted notes framed in turn 1, status-only turn records,
self-mailbox output, persisted `exit_proof` on close and `get_session`, and
purge deleting unshared artifacts while preserving shared artifacts).

Epic acceptance: under `auto_deny`, a caller can start a session from inline
instructions with notes delivered in its first turn, read every turn's record,
and purge the session with exit proof, without a role file and without a person
present.

Whole-Epic validation (`9d4f19c9..6edcee61`): verified across all four member
Tasks (`53b3eadc` `TASK-128`, `2a0b229b` `TASK-129`, `272335e5` `TASK-130`,
`2ea88581` `TASK-131`) and validation remediations (`8bc955e4`, `7581a9aa`,
`6edcee61`) by direct cross-Task seam and parent-constraint audit (`0` edits in
`crates/dolgorae-spi` or `crates/drivers/*`; `CORE GROUP TOTAL` `19,068 / 22,000`
via `python3 tools/check_v2_guards.py`), full 4-layer `make test` (`test-prepare`,
`test-unit`, `test-int`, `test-e2e`) passing on `6edcee61`, and independent
whole-Epic technical review (`claude-opus-5-5`, Ordinal 4 confirmation) returning
`APPROVE` with zero blocking defects and one non-blocking cosmetic source list-marker
note on `docs/specs/README.md` §3.2.

## EPIC-031: Session Activity Status

Status: `COMPLETED`
Depends on: `EPIC-030`.

Goal: Give external observers one provider-neutral answer to whether a session
is working, waiting on them, finished, or failed, in the vocabulary that
terminal-hosted agents already report.

### TASK-119: Derive Activity Status in Core

Status: `COMPLETED` (`fe01e12`, validation hardening in `7c53937`)
Depends on: `EPIC-030`.

Compute each live session's activity status from durable events, following the
`TASK-107` state machine. Cover delegation and daemon restart recovery.

Verification: unit tests in `crates/dolgorae-core/src/activity.rs` and
integration tests in `crates/dolgorae-core/tests/activity_status_tests.rs` cover
every transition, concurrent blocker precedence
(`auth > quota > rate_limit > question > permission`), `done` persistence,
`completed_after_denial` vs `OUTPUT_SCHEMA_MISMATCH`, unrecovered error
preservation across `interrupted` completions, duplicate `TurnCompleted`
filtering, delegation isolation, daemon restart recovery, failed active-session
`resume` rollback, and idempotent SQLite `v7 -> v8` migration/backfill.

### TASK-120: Expose Activity Status Through the API, MCP, and CLI

Status: `COMPLETED` (`17f71f1`, SSE gap catchup in `7c53937`)
Depends on: `TASK-119`.

Add the status to the session snapshot, emit an event on each transition,
return it from the MCP session tools, and add a CLI query. The change is
additive, and the lifecycle `status` is unchanged. Synchronize
`docs/protocol/openapi-v2.yaml` and `docs/protocol/mcp-v2.md`.

Verification: API HTTP/SSE (`task120_http_snapshot_sse_activity_status_and_pre_close_ordering`),
MCP (`task120_mcp_session_tools_expose_activity_status_and_preserve_d11`), and
CLI (`task120_cli_session_activity_json_and_human_output` for
`dolgorae session activity <session_id>`) tests cover the new surface, durable
`activity_status_changed` ordering before `session_closed`, optimistic
concurrency alignment (`interaction_revision <= session_revision`), and D11
`context_refs` omission while preserving every existing response field.

### TASK-121: Verify Status Parity Across the Three Drivers

Status: `COMPLETED` (`4107a69`)
Depends on: `TASK-120`.

Run one scenario set against all three drivers and assert that each produces
the same status sequence.

Verification: `crates/dolgorae-cli/tests/activity_status_parity.rs` passes
across all three offline fakes (`codex-app`, `claude-wire`, `agy-acp`) for all 7
shared black-box scenarios (basic lifecycle & `done` persistence with SSE
`Last-Event-ID` replay, interactive permission approval, turn interrupt,
classified errors, unexpected exit, clean close while working, and daemon
restart recovery/resume) plus `blocked/question` parity on `codex-app` and
`claude-wire`. An opt-in live parity stub (`#[ignore]`, `DOLGORAE_LIVE_SMOKE=1`)
is included; live provider CLI execution was skipped per Master's opt-out
(`skipped/unverified`).

Epic acceptance: the same scenario yields the same activity status sequence on
`codex-app`, `agy-acp`, and `claude-wire`, and Gul needs no change to keep
working.

Whole-Epic validation (`76662dc..7c53937`): verified across all three member
Tasks (`fe01e12` `TASK-119`, `17f71f1` `TASK-120`, `4107a69` `TASK-121`) and
validation remediation (`7c53937`) with zero edits to `crates/dolgorae-spi` or
`crates/drivers/*/src/*` (`CORE GROUP TOTAL` `20,249 / 22,000` via
`python3 tools/check_v2_guards.py`), full 4-layer `make test` (`test-prepare`,
`test-unit`, `test-int`, `test-e2e`) passing, and independent `herdr` / `codex`
(`gpt-6.3-astra`, `high`) reviews across all member Tasks and the cumulative
Whole-Epic range (all actionable findings resolved and re-verified). Opt-in live
CLI parity (`DOLGORAE_LIVE_SMOKE=1`) remains honestly recorded as
`skipped/unverified` per Master's scope decision.

## EPIC-032: Haeryong & Aquarium Integration (Stage 3)

Status: `PLANNED`
Depends on: `EPIC-030` and `EPIC-035`. The Aquarium Task also depends on `EPIC-031`.

Goal: Bring the first two ecosystem consumers after Gul onto Dolgorae v2. They
integrate differently, so each has its own Task.

### TASK-122: Support Haeryong's Integration as an API Consumer

Status: `PLANNED`
Depends on: `EPIC-030` and `EPIC-035`.

Haeryong runs wiki-manager sessions on Codex, Claude, and Agy. It starts its
own `dolgorae serve` with a dedicated home and socket and uses the UDS HTTP
API, not the MCP server. For orphan-session discovery after a crash or lost
create response, it uses `EPIC-036` (`TASK-138`) `context_refs` on
`POST /v2/sessions` and indexed `GET /v2/sessions?context_ref=...` filtering.
It integrates once, after all three drivers are
verified under the contract, and it builds that integration in its own
repository. It counts a driver as verified when the settings are applied
through the Dolgorae driver and reported in the effective settings.

Dolgorae's part is to give Haeryong the verified contract, the qualified
provider versions for each driver, and the live results from `TASK-127`,
`TASK-114`, and `TASK-117`; to fix contract defects that the integration
finds; and to take part in a joint acceptance run.

Verification: a joint authorized run, using Haeryong's daemon instance,
completes a judgment session without tools, a manager session, and a
workspace-writing session on each driver that Master has not refused;
`make test` passes.

### TASK-132: Integrate Aquarium Workflows

Status: `PLANNED`
Depends on: `EPIC-031`.

Integrate Aquarium workflows with the Dolgorae v2 External Host MCP, Scoped
Actor delegation, and the `skills/use-dolgorae/SKILL.md` v2 procedures. This is
the Aquarium half of the earlier `TASK-122` scope.

Verification: an Aquarium workflow completes a delegated review through the
External Host MCP; the skill describes the procedures it used.

Epic acceptance: Haeryong's joint acceptance run passes, and an Aquarium
workflow runs through Dolgorae v2 with the published skill.

## EPIC-033: Deprecated Capability Field Removal

Status: `PLANNED`
Depends on: `EPIC-030` and the Gul release that reads the replacement fields.

### TASK-123: Remove the Deprecated Capability Fields

Status: `PLANNED`
Depends on: `EPIC-030` and the Gul release that reads the replacement fields.

Remove the boolean capability fields that `TASK-110` marked deprecated from the
SPI, the API, and the protocol documents. All three drivers report the
replacement fields by then.

Verification: the released Gul version is confirmed to read the replacement
fields; `make test` passes.

Epic acceptance: no deprecated capability field remains, and Gul is unaffected.

## EPIC-037: Aquarium Service Profile Conformance

Status: `PLANNED`
Depends on: `EPIC-036`. This Epic is optional, and Master decides whether and
when it runs.

Goal: Let Gul learn Dolgorae's contract from the daemon instead of from
configuration: which API it serves, what each operation does, and how each
error should be handled. The scope and the shared interface text are those
cited in `EPIC-036`. At planning time the socket transport already met the
shared service profile, while the daemon had no describe document, the error
body carried only `code`, `message`, and `details`, the session list was
unpaged, and no request recorded who sent it.

Master accepted these rules on 2026-11-29:

- Dolgorae keeps its native `/v2` response and error shapes and declares them (D7). It adds no second, enveloped API.
- Every change is additive. A superseded behavior follows the deprecate, then remove procedure.
- Error handling metadata is one static table per code in the manifest (D8). Gul never shows Dolgorae's `message` or `details` to a remote user, so neither needs to change.
- The client context headers that Gul sends are advisory (D9). Dolgorae records them and refuses nothing because of them. A request without them comes from a local host. Gul alone enforces origin and re-authentication.
- Gul keeps routing the operations it routes today (D16). Its existing Dolgorae integration is a recorded exception to the shared registration and manifest rules (D32): Gul finds the executable, starts `dolgorae serve` when it is absent, and uses its built-in v2 client with its current operations. Gul never terminates `dolgorae serve`. Gul therefore keeps working without this Epic, which stays optional.

### TASK-141: Serve the Describe Document and the Operation Manifest

Status: `PLANNED`
Depends on: `EPIC-036`.

Update `docs/specs/README.md` first. Serve `GET /aquarium/v1/describe` and
`GET /aquarium/v1/operations` beside `/v2`. The describe document names the
tool and its version, the peer check, the `/v2` API with its native envelope,
the SHA-256 of `docs/protocol/openapi-v2.yaml`, the per-session event stream
with its resynchronization event, and the session list as the source that Gul
polls to discover sessions. The manifest lists every operation with its
class, whether Gul may route it remotely, its idempotency mode, and its
preconditions. An entry that is alone on its method and path takes the
OpenAPI `operationId` as its ID; entries that share a method and path each
take their own ID and name the shared `operationId`. The manifest also
carries one static table of the canonical error codes with the HTTP status, action class, and retry rule
of each. The operations marked remote are the ones Gul routes today. Master
accepts the class of each operation before this Task completes. Synchronize
`docs/protocol/openapi-v2.yaml`.

Verification: API tests cover both documents; a test fails when the digest
differs from the checked contract, and another when an operation or an error
code exists in the contract and not in the manifest, or the reverse; existing
responses keep every current field; `make test` passes.

Review items for this Task:

- Review R1-19: the digest covers the bytes of one contract file, while the manifest's classes, remote marks, and error table sit outside it, so a manifest can change them within the first-release remote scope of the interface text while the pinned digest still matches. Settle with the interface text how the manifest is bound to the pin.
- Review R1-03 and R3-12: the interface text now gives each entry its own ID and names the shared `operationId` when several entries share a method and path, with a `variant` that names one request schema. Check every `/v2` operation for request shapes that share a method and path before fixing the manifest's IDs.

### TASK-142: Add Error Fields, Download Headers, and Session List Paging

Status: `PLANNED`
Depends on: `TASK-141`.

Add `retryable` to the error body, in agreement with the manifest table. Send
`Content-Disposition: attachment` and `X-Content-Type-Options: nosniff` on
artifact reads. Add a bounded `limit` and an opaque page token to the session
list, in the API and the CLI. A request without `limit` returns the full list
as it does today; mark that form deprecated, and bound it only after Gul reads
pages. Synchronize `docs/protocol/openapi-v2.yaml` and
`docs/protocol/mcp-v2.md`.

Verification: API tests cover the error field for every code, the two headers,
and a list that spans several pages, alone and with each filter; a request
without `limit` returns what it returned before; `make test` passes.

### TASK-143: Record the Client Context for Audit

Status: `PLANNED`
Depends on: `TASK-141`.

Record the client context headers of each request that changes state in a
durable audit record: the client, the actor, the principal reference, the
request ID, the origin, and the authentication strength. Bound each value, and
store a request without the headers as a local host. Decide in
`docs/specs/README.md` how long a record is kept and how it is read. Dolgorae
treats every value as opaque and branches on none of them. Synchronize
`docs/protocol/openapi-v2.yaml`.

Verification: core and API tests cover a request with every header, with
none, and with an oversized or malformed value, and confirm that no request is
refused because of a header; `make test` passes.

Epic acceptance: Gul can read Dolgorae's contract digest, operation classes,
and error table from the daemon; a state-changing request leaves an audit
record of its client context; and every client that sends none of the new
inputs behaves as it did before.

## EPIC-038: Unified Grok Build CLI v2.0 Driver (`driver-grok-acp`)

Status: `COMPLETED`
Depends on: `EPIC-031`.

Goal: Add `driver-grok-acp` (`driver_id = "grok-acp"`) targeting the unified
Grok Build CLI v2.0 (`grok 2.0.21 [unified]`, invoked via `grok agent
--no-leader stdio`), which supersedes legacy `cursor-agent`. Keep
`dolgorae-spi`, `dolgorae-core`, `dolgorae-api`, and `dolgorae-mcp` untouched,
extend shared child-process API-key scrubbing with `XAI_API_KEY` and
`CURSOR_API_KEY`, and verify conformance and 4-driver activity-status parity.

### TASK-144: Characterize Grok 2.0.21 and Record ADR-004

Status: `COMPLETED`
Depends on: `EPIC-031`.

Characterized `grok 2.0.21` (`grok agent --no-leader stdio`, `grok whoami
--format json`, `grok about --json`) in isolated temporary workspaces without
mutating `~/.dolgorae` or `~/.grok`, recorded `ADR-004` (10-crate workspace
expansion, `grok` banned-term guard, `XAI_API_KEY`/`CURSOR_API_KEY` scrubbing,
and dropping separate `driver-cursor-acp`), documented the 20-dimension matrix
and 4-provider constraint table in `docs/protocol/drivers-v2.md`, and aligned
`docs/architecture/README.md`, `docs/specs/README.md`, `docs/roadmap/README.md`,
`AGENTS.md`, `README.md`, and `skills/use-dolgorae/SKILL.md`.

### TASK-145: Expand Guards, Shared Env Scrubbing, and Implement Base `driver-grok-acp`

Status: `COMPLETED`
Depends on: `TASK-144`.

Expanded `tools/check_v2_guards.py` and `tools/test_check_v2_guards.py` to 10
workspace crates (`driver-grok-acp`) plus `grok` banned-term scanning, added
`XAI_API_KEY` and `CURSOR_API_KEY` to `DENIED_API_KEY_ENV_VARS` in
`dolgorae-driver-runtime` (`1,995 / 2,000` prod lines), implemented the
five-module `driver-grok-acp` crate (`lib`, `launch`, `protocol`, `translate`,
`session`; `2,199 / 2,200` prod lines) wired into `dolgorae-cli`, and passed all
10 shared base conformance scenarios + negative controls and runtime env/exit
proof tests against `tests/fake_grok_acp.py`.

### TASK-146: Meet the Session Constraint Contract on Grok

Status: `COMPLETED`
Depends on: `TASK-145`.

Implemented `EPIC-034` session constraints, effective settings reporting,
subscription-only auth enforcement (`grok whoami --format json` + `grok about
--json` + `-32000 Auth` classification), truthful `unverified`/fail-closed
reporting for constraints not enforced under `grok agent --no-leader stdio`,
caller MCP silent `allow` matching (`MCPTool` `<server>__<tool>`), extended
`ToolActivity` extraction with per-turn `toolCallId` metadata carry-over, and
passed shared constraint conformance scenarios `11`–`18` plus
`tests/grok_constraints.rs`.

### TASK-147: Verify Grok 2.0.21 Live and 4-Driver Activity Status Parity

Status: `COMPLETED`
Depends on: `TASK-146`.

Added opt-in isolated live verification (`tests/live_grok_constraints.rs`,
`DOLGORAE_LIVE_SMOKE=1`), verified all 5 live tests (`live_grok_01`–`05`)
against installed `grok 2.0.21` (calibrating `CLOSE_RPC_TIMEOUT = 3s`,
`session/resume` retry on `held_by_other_process` / `quitting_grok`,
`tool_call -> tool_call_update` metadata carry-over for `paths_written`, and
`AQUARIUM_CONTEXT` forwarding into `mcpServers[].env`), registered `"2.0.21"` in
`QUALIFIED_VERSIONS`, extended `crates/dolgorae-cli/tests/activity_status_parity.rs`
and `cli_e2e.rs` to all four Tier-1 drivers, and passed full `make test`.

Epic acceptance: `driver-grok-acp` passed all 18 shared conformance scenarios
plus 8 negative controls, passed 4-driver `activity_status_parity` and `cli_e2e`,
passed all 5 isolated live verification tests on `grok 2.0.21`, stayed within
production line budgets (`dolgorae-driver-runtime: 1995/2000`,
`driver-grok-acp: 2199/2200`, core group `20251/22000`), and passed full
`make test`.

## EPIC-039: ZCode App-Server Driver (`driver-zcode-app`)

Status: `COMPLETED`
Depends on: `EPIC-038`.

Goal: Add `driver-zcode-app` (`driver_id = "zcode-app"`, 11th Rust workspace
crate, within the per-driver line budget of `5,000` that `ADR-005` sets) speaking ZCode
Protocol v1 directly over stdio NDJSON (`ELECTRON_RUN_AS_NODE=1`
`<ZCode.app>/Contents/MacOS/ZCode` `<ZCode.app>/Contents/Resources/glm/zcode.cjs
app-server --stdio`, with explicit `DOLGORAE_ZCODE_BIN` and
`DOLGORAE_ZCODE_APP_BUNDLE` overrides for offline fake executables and custom
installs; zero `herdr` or PTY coupling). Keep `dolgorae-spi`, `dolgorae-core`,
`dolgorae-api`, and `dolgorae-mcp` completely untouched, reuse the user's
existing Z.AI Individual Coding Plan subscription login read-only via
`provider/updateAccountConfig` and on-demand
`interaction/requestProviderRuntimeHeaders` (supporting plaintext,
signed-bundle macOS Keychain `enc:v2:os:`, and the `ADR-005`-selected `enc:v1:`
policy without mutating `~/.zcode/v2/{setting.json,credentials.json,provider_config.json}`
or macOS Keychain items), and bring all five Tier-1 drivers (`codex-app`,
`claude-wire`, `agy-acp`, `grok-acp`, `zcode-app`) to identical conformance and
`activity_status` parity (including `blocked/question` parity via
`interaction/requestUserInput`).

Planning baseline (verified live on 2026-12-17 in an isolated temp workspace
against `ZCode.app 4.2.1` / `zcode 0.18.4`):

- **Launch, probe identity & catalog binding**: `zcode --version` and `zcode
  doctor --json` both report `0.18.4`, while the Desktop bundle is `ZCode.app
  4.2.1`. Launching `<bundle>/Contents/MacOS/ZCode` with
  `ELECTRON_RUN_AS_NODE=1` and `<bundle>/Contents/Resources/glm/zcode.cjs
  app-server --stdio` while binding `ZCODE_BUILTIN_PROVIDER_CONFIG_FILE` (the
  newer of the cached Desktop catalog under
  `~/.zcode/v2/runtime/provider/<platform>-<arch>/<appVersion>/endpoint-<sha256[:32]>/zcode-builtin.json`
  and `<bundle>/Contents/Resources/config/provider/zcode-builtin.json`, copied
  to a private `PrivateTempDir`) starts the stdio app-server without modifying
  `~/.zcode` configuration or credential files. `TASK-148` defines exact
  `probe()` command/env (`ELECTRON_RUN_AS_NODE=1`, never launching the GUI),
  the hashed file and `start_session()` version source for conformance scenario
  11, precedence between `DOLGORAE_ZCODE_BIN` and `DOLGORAE_ZCODE_APP_BUNDLE`,
  whether `0.18.4` or `4.2.1` is the canonical qualified version token, and
  whether `ZCODE_PERSONAL_PROVIDER_CONFIG_FILE` is omitted/bound to an empty
  private temp file or copied to `PrivateTempDir` to prevent writes or
  usage-billed personal-provider bypasses.
- **Subscription auth overlay & trust boundary**: Verify
  `~/.zcode/v2/setting.json` selects the Z.AI Individual Coding Plan
  (`providerFamilyDomain == "zai"`,
  `providerFamilyConnectionSelections.zai.kind == "individual-coding-plan"`),
  read `~/.zcode/v2/credentials.json` read-only (for `enc:v2:os:`, verify
  `ZCode.app` + `keyring.darwin-arm64.node` using the `ADR-005`-specified
  `codesign --verify -R <designated-req-or-team-id>` check—or documented
  non-trust-boundary sanity check with TOCTOU caveat—and decrypt through the
  signed `ZCode` binary strictly over a private pipe, never via argv/env/stderr,
  zeroizing driver-owned secret buffers on drop and redacting all emitted
  output/logs within the realistic serialization/I/O boundary documented in
  `ADR-005`), send `provider/updateAccountConfig` (`basedOnZCodeBuiltinRevision
  = "zcode-builtin:<rev>:<sha256(resolved_config_path)>"`), and service
  `interaction/requestProviderRuntimeHeaders` only for matching provider/access
  while honoring `ADR-003` D11 (reverse-request responses for
  `interaction/requestProviderRuntimeHeaders`, `session/requestRuntimePreferences`,
  and `session/readReplyLanguage` carry only provider-auth or runtime-preference
  data, never `AQUARIUM_CONTEXT`, Dolgorae session IDs, or `DOLGORAE_*` values).
  Live smoke confirmed `GLM-5.4` (`thoughtLevel: low|high|max`),
  `turn.completed` (`"PONG"`), `session/usage`, and `session/close: {"closed":
  true}`.
- **Wire protocol**: NDJSON omitting `"jsonrpc"` (already accepted by
  `dolgorae_driver_runtime::parse_jsonrpc_line`); outbound RPCs
  `runtime/capabilities`, `provider/updateAccountConfig`, `session/create`
  (`workspace: {workspacePath, workspaceKey}`, `mode`, `model`, `thoughtLevel`,
  `persistence: "immediate"|"deferred"`, `titleGenerationEnabled`,
  `toolAllowlist`, `toolDenylist`, `additionalDirectories`, `mcpServers`,
  `offPeakToolEnabled`, `dynamicWorkflowEnabled`), `session/resume`,
  `session/setModel`, `session/setThoughtLevel`, `session/setMode`,
  `session/subscribe` (`deliveryKind: "desktop-continuous"`), `session/send`,
  `session/stop`, `session/close`, `session/usage`, `mcp/list`; independent
  reverse requests `session/requestRuntimePreferences`,
  `session/readReplyLanguage`, `interaction/requestProviderRuntimeHeaders`,
  `interaction/requestPermission`, and `interaction/requestUserInput`.
- **Guard & budget notes**: `tools/check_v2_guards.py` already includes
  `("zcode", re.compile(r"zcode", re.IGNORECASE))` in `BANNED_TERM_PATTERNS`
  (keep it enforced on isolated core crates and `dolgorae-driver-runtime`).
  `dolgorae-driver-runtime` is currently `1,995 / 2,000` prod lines; keep
  ZCode-specific API-key/auth/base-URL env scrubbing inside `driver-zcode-app`
  via existing `ChildEnvPolicy::deny_key` (zero runtime lines, preserving the
  `zcode` banned-term guard), and reclaim lines in `env.rs` only if `TASK-148`
  justifies adding a genuinely cross-provider non-ZCode variable to
  `DENIED_API_KEY_ENV_VARS` that would otherwise breach `2,000` lines.

### TASK-148: Characterize `zcode 0.18.4 app-server` Across 20 Dimensions and Record ADR-005

Status: `COMPLETED`
Depends on: `EPIC-038`.

Result (2026-12-20): characterization is recorded in
`docs/protocol/drivers-v2.md` §3b and §4.5, and Master accepted `ADR-005`. Where
the baseline above or a later Task leaves a choice open or differs, `ADR-005`
decides. The main differences are:
- use only the catalog in the signed app bundle, not the newer of two catalogs;
- `enc:v1:` fails closed;
- the per-driver line budget rises to `4,000` (`5,000` since `TASK-150`), with seven modules instead of five;
- enforced write constraints need `config_isolation` without the shell and
  subagents, and isolated sessions cannot be resumed;
- caller-supplied MCP servers are refused, because `mcp/list` does not report the
  session's own connection.

Not observed and owned by `TASK-151`: a session with the real `HOME`, including
its writes under `~/.zcode`, and hooks in a workspace the user already trusted.

Complete isolated live characterization of `zcode 0.18.4` (`ZCode.app 4.2.1`,
`app-server --stdio`) covering all 20 canonical rows of
`docs/protocol/drivers-v2.md` §4.1–§4.4 (explicitly including row 6 structured
output, row 9 process crash/EOF, row 10 expired auth/quota/rate limits, row 15
access-mode read/write/network, and row 18 web tool scope/observability) plus
ZCode-specific dimensions without mutating `~/.dolgorae`,
`~/.zcode/v2/{setting.json,credentials.json,provider_config.json}`, or macOS
Keychain items: verify `session/resume` (including immediate close-to-resume
timing), `session/stop` interrupt and post-interrupt usability,
`interaction/requestPermission` (command, file edit, MCP tool calls,
denial-ended turn status per spec §11.2 #5) and `interaction/requestUserInput`
(`AskUserQuestion`, `McpElicitation`), `toolAllowlist`/`toolDenylist`,
`additionalDirectories` (`read_roots`), `persistence: "deferred"` vs
`"immediate"` (whether `deferred` persists after turn 1), ZCode state roots and
write targets of `provider/updateAccountConfig` and resumable sessions (noting
any provider-managed history files per `TASK-114` Agy precedent) plus
`ZCODE_PERSONAL_PROVIDER_CONFIG_FILE` isolation/bypass behavior, `mcpServers`
attach sync/async behavior and `mcp/list` tool counts, ambient user MCP/hook
isolation (observed 9 ambient MCPs and user hook firing by default),
approval-bypass vectors (whether ambient user hooks, workspace-local
hooks/configs, or saved permission grants can auto-approve bypassing
`interaction/requestPermission`), `AQUARIUM_CONTEXT` forwarding (to shell
commands and injected stdio MCP servers), `HC_TERMINAL_ID`, and a complete
static + live audit of all auth, base-URL, and billing env vars read by
`zcode.cjs` (including `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`,
`ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_BASE_URL`, `GOOGLE_GENERATIVE_AI_API_KEY`,
and any Z.AI/GLM/Zhipu variables). Record `ADR-005` in
`docs/architecture-decision-records/README.md`:
- amend `ADR-001` Decisions 1 and 3, **explicitly supersede/narrow `ADR-001`
  Rejected Alternative #3** ("Embedding `zcode` or proprietary harness runtimes"
  and the documented-local-CLI-protocol rationale, recording Master's decision
  for ZCode Protocol v1), and update `ADR-001`'s Status line;
- amend `ADR-002` Amendments 1 and 4 and Decision 6 and resolve `ADR-004`
  Rejected Alternative #3;
- codify the daemon-side credential-handling boundary (in both `ADR-005` and
  `docs/specs/README.md` §13.2): allowed read-only targets, pipe-only decryption
  helper contract (zero argv/env/stderr secret exposure), `codesign --verify -R`
  designated requirement / Team ID pinning (or explicit non-trust-boundary
  sanity-check classification with TOCTOU caveat), fail-closed behavior on
  verification/decryption failure, in-memory secret retention/cache lifetime,
  realistic zeroization scope (driver-owned buffers vs `serde_json::Value`/tokio
  I/O buffers), and `auth_mode` evidence class;
- decide the `enc:v1:` policy explicitly: delegate decryption over the signed
  `ZCode` Node binary pipe (`node:crypto`, zero new Rust crates), fail closed
  (`DriverErrorKind::Auth` / `DriverError::Unsupported`), or explicitly approve
  a specific workspace crate;
- lock `probe()` command/env (`ELECTRON_RUN_AS_NODE=1`), hashed binary identity
  and `start_session()` version source (scenario 11), `DOLGORAE_ZCODE_BIN` vs
  `DOLGORAE_ZCODE_APP_BUNDLE` override precedence, and qualified version
  identity (`0.18.4` vs `4.2.1`);
- record a module-level production line-budget estimate against `<= 2,200` lines
  and an explicit contingency if exceeded (Master-approved budget amendment or
  documented scope narrowing, never moving ZCode logic into shared runtime/SPI).
Add §3b, §4.0 5th column, §4.5 (20-dimension matrix), and §6 row in
`docs/protocol/drivers-v2.md`, and align `docs/architecture/README.md`,
`docs/specs/README.md`, `docs/roadmap/README.md`, `AGENTS.md`, `README.md`, and
`skills/use-dolgorae/SKILL.md`.

### TASK-149: Expand Guards to 11 Crates and Implement Base `driver-zcode-app`

Status: `COMPLETED`
Depends on: `TASK-148`.

Expand `tools/check_v2_guards.py` and `tools/test_check_v2_guards.py` to 11
workspace crates (`EXPECTED_DRIVER_CRATES += "driver-zcode-app"`; keep budgets
aligned with `ADR-005`, which then set `22,000 / 2,000 / 4,000`, and preserve the existing `zcode` banned-term guard across isolated
crates and `dolgorae-driver-runtime`). Strip all ZCode-specific auth, base-URL,
and billing env vars inside `driver-zcode-app` via `ChildEnvPolicy::deny_key`;
only add genuinely cross-provider non-ZCode API-key variables to
`DENIED_API_KEY_ENV_VARS` if justified by `TASK-148`, reclaiming lines in
`crates/drivers/dolgorae-driver-runtime/src/env.rs` only if needed to keep
`dolgorae-driver-runtime <= 2,000` prod lines. Implement the seven-module
`driver-zcode-app` crate (`lib`, `launch`, `protocol`, `translate`, `session`,
`credentials`, `catalog`, split further where a file had two jobs; within the `ADR-005` budget and zero unapproved external crates) with
`provider/updateAccountConfig`, read-only Coding Plan credential resolution
(plaintext, signed `ZCode.app` Keychain `enc:v2:os:`, and the `ADR-005`-selected
`enc:v1:` strategy), on-demand `interaction/requestProviderRuntimeHeaders`
honoring `ADR-003` D11 (never sending `AQUARIUM_CONTEXT`, session IDs, or
`DOLGORAE_*` in `requestProviderRuntimeHeaders`, `requestRuntimePreferences`, or
`readReplyLanguage` responses), explicit secret redaction across all emission
paths (avoiding raw unredacted `StderrTail` logging or redacting prior to stderr
tail/debug logging, framing/RPC error messages, `Debug` impls, raw/unknown
payloads, and decryption helper stdout, verified with canary-secret negative
tests), and independent reverse-request dispatch. Define and implement the
hermetic offline test fixture contract: `tests/fake_zcode_app.py` (strict argv
and wire validation), temporary fake bundle layout for
`DOLGORAE_ZCODE_APP_BUNDLE` alongside direct `DOLGORAE_ZCODE_BIN` override,
isolated temp-`HOME` `~/.zcode/v2` fixtures covering subscription and
`usage_billed` (scenario 12) variants, and a test-only codesign/Keychain seam
that never weakens production fail-closed verification. Pass shared base
conformance scenarios `01`–`10` plus negative controls in `tests/conformance.rs`
and `tests/zcode_runtime_env.rs`. Add `driver-zcode-app` to root `Cargo.toml`
(`members` and `workspace.dependencies`) and `Cargo.lock`, register
`Arc::new(ZcodeAppDriver::new())` in `crates/dolgorae-cli/Cargo.toml` and
`crates/dolgorae-cli/src/main.rs` (updating its 5-driver ID unit test), and
update `crates/dolgorae-cli/tests/cli_e2e.rs` (`DOLGORAE_ZCODE_APP_BUNDLE` offline fake
wiring, 5-driver `driver list`, and 5-driver probe env scrubbing) so full
`make test` passes hermetically without touching any live ZCode install.

### TASK-150: Meet the Session Constraint Contract on ZCode

Status: `COMPLETED`
Depends on: `TASK-149`.

Wire `EPIC-034` `SessionConstraints` (`write_scope`, `read_scope`, `read_roots`,
`network_access`, `non_persistent_history`, `tool_surface`, `config_isolation`,
`web_search`) and `effective_settings` in `driver-zcode-app` strictly per
`TASK-148` empirical evidence (failing closed with `DriverError::Unsupported` on
unenforceable `required: true` constraints and reporting `unverified` honestly
on `required: false`, keeping affected constraints `unverified` whenever any
unisolated hook, saved-grant, or agent-profile approval bypass remains per spec §13.4). Enforce
pre-creation subscription-only auth (rejecting `UsageBilled` with
`DriverErrorKind::Auth`) and prevent usage-billed personal-provider bypasses
(either by omitting/isolating `ZCODE_PERSONAL_PROVIDER_CONFIG_FILE` per
`TASK-148` or by validating every `session/create.model` and `session/setModel`
target against the active Coding Plan catalog and rejecting non-Coding-Plan
models with `DriverErrorKind::Auth`, covered by a negative control). Implement
truthful `supports_caller_mcp_attach_verification()` plus silent caller MCP
`allow` and `AQUARIUM_CONTEXT` propagation into `mcpServers[].env` (preserving
`ADR-003` D11 on reverse-request responses), hard-deny `FileChangeApproval`
writes targeting `read_roots` across all approval policies, populate extended
`ToolActivity` fields, and pass shared constraint conformance scenarios `11`–`18`
plus negative controls in `tests/conformance.rs` and dedicated
`tests/zcode_constraints.rs`.

### TASK-151: Verify `zcode 0.18.4` Live and 5-Driver Activity Status Parity

Status: `COMPLETED`
Depends on: `TASK-150`.

Add isolated opt-in live verification (`tests/live_zcode_constraints.rs`, gated
on `DOLGORAE_LIVE_SMOKE=1`, 5 live tests never mutating `~/.dolgorae`,
`~/.zcode/v2/{setting.json,credentials.json,provider_config.json}`, or macOS
Keychain items, asserted via pre/post SHA-256 digests on those `~/.zcode/v2`
files), starting with whether ZCode repeats the `inputId` of `session/send`,
because `TASK-149` matches turns through it; calibrate `driver-zcode-app` and
`tests/fake_zcode_app.py` to live findings, and register the `ADR-005`-qualified version token (e.g. `"0.18.4"`)
in `QUALIFIED_VERSIONS` in `crates/drivers/driver-zcode-app/src/lib.rs`. Extend
`crates/dolgorae-cli/tests/activity_status_parity.rs` (all 5 drivers across all
7 lifecycle scenarios plus `blocked/question` parity alongside `codex-app` and
`claude-wire`, and opt-in live parity) and `crates/dolgorae-cli/tests/cli_e2e.rs`
(`zcode-app` denial-ended turn E2E, building on `TASK-149`'s 5-driver fake
wiring). Synchronize `docs/protocol/drivers-v2.md` (§5.5 fake discrepancies and
live calibrations), `docs/specs/README.md`, `docs/roadmap/README.md`,
`skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md`, and pass full `make test`.

Result: all five live tests passed on `zcode 0.18.4`. ZCode still writes a final
answer after a denial, so its denied turn ends as `completed` with
`denied_interactions_count: 1`, which `cli_e2e.rs` asserts. The live parity test
now covers all five drivers but was not run (`skipped/unverified`). Hooks in a
workspace that the user already trusted remain `unobserved`.

Epic acceptance: `driver-zcode-app` passed all 18 shared conformance scenarios
plus negative controls, passed 5-driver `activity_status_parity` (including
`blocked/question`) and `cli_e2e`, and passed its isolated live verification suite
on `zcode 0.18.4` (`ZCode.app 4.2.1`) without `herdr` (with equal pre/post digests
of `~/.zcode/v2/{setting.json,credentials.json,provider_config.json}` and zero
`~/.dolgorae` or Keychain mutation). `dolgorae-spi`, `dolgorae-core`,
`dolgorae-api`, and `dolgorae-mcp` stayed untouched, all line budgets hold
(`dolgorae-driver-runtime: 1995/2000`, `driver-zcode-app: 4103/5000`, core group
`20253/22000`), and full `make test` passed. After the live tests, the review of
the whole Epic led to three more changes: the driver refuses prompts that start
with `/rewind` or `/fork`, applies a requested effort on resume, and reads longer
lines. These were tested offline, except for the line limit, and not live.
`TASK-152` verified the effort on resume live.

### TASK-152: Correct `driver-zcode-app` After an Outside Review

Status: `COMPLETED`
Depends on: `TASK-151`.

Correct the confirmed findings of a review that arrived after the Epic was
accepted:
- `probe()` reports a failed signature check as the reason why the driver is
  unavailable. As an error, it ended `dolgorae driver list` without a daemon, so
  the other four drivers were not listed either.
- Every read-only session starts without `Write` and `Edit`, because ZCode
  approves their use under `.zcode/workflow-drafts` by itself.
- Each turn names only the output schema that its answer is checked against. Role
  instructions that start with `/rewind` or `/fork` are refused.
- The specification, the protocol document, and `ADR-005` name ZCode where it was
  missing and describe the real modules.

Result: offline tests cover each correction, and the five live tests passed;
`docs/protocol/drivers-v2.md` §4 records the two runs. The review also asked for
`GLM-5-Turbo` without an explicit effort. The live run showed that the Coding Plan
does not offer this model, so no code was added, and the model list in §3b was
corrected. Master declined the other proposals of the review: a change of the
shared conformance harness, moving files, tests of the decryption helper, and a
live parity run over all five drivers.

## EPIC-040: Phase 1 Consumer Hardening for Doksuri and Gul

Status: `COMPLETED`
Depends on: `EPIC-039`.
Canonical Outcomes: [docs/specs/README.md](../specs/README.md) (§7, §11.1, §11.4, §13.3, §13.4, §13.6, §14.1), [docs/architecture-decision-records/README.md](../architecture-decision-records/README.md) (`ADR-002` §5, `ADR-005` §9), [docs/protocol/openapi-v2.yaml](../protocol/openapi-v2.yaml), [docs/protocol/mcp-v2.md](../protocol/mcp-v2.md), [docs/protocol/drivers-v2.md](../protocol/drivers-v2.md), [docs/protocol/provider-differences.md](../protocol/provider-differences.md), [docs/deferred-feedback/README.md](../deferred-feedback/README.md) (`DF-V2-006`, `DF-V2-010`), [skills/use-dolgorae/SKILL.md](../../skills/use-dolgorae/SKILL.md), [config.template.yaml](../../config.template.yaml), [CHANGELOG.md](../../CHANGELOG.md).

Goal: Deliver four 100% additive, backward-compatible Phase 1 consumer-hardening
improvements preparing Dolgorae v2 for Doksuri and Gul adoption ahead of `Gul
INIT-08` without bumping SQLite `SCHEMA_VERSION` (`8`), altering existing
unconstrained `Gul` or `Haeryong` behavior, removing deprecated
`DriverCapabilities` booleans (`EPIC-033` stays `PLANNED`), changing the fixed
`~/.dolgorae` default home (`ADR-002` Amendment 3), or modifying `~/.local/bin/dolgorae`,
`~/.agents/skills/use-dolgorae`, or `~/.dolgorae` during Phase 1 verification.

### TASK-153: Allow Opt-In Unverified Caller MCP Forwarding Across All Five Drivers

Status: `COMPLETED`
Depends on: `EPIC-039`.

Result: Synchronized `docs/specs/README.md` (§11.1, §13.3, §13.4, §13.6),
`ADR-002` §5, `ADR-005` §9,
`docs/protocol/{openapi-v2.yaml,mcp-v2.md,drivers-v2.md,provider-differences.md}`,
`skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md` (`v0.2.1 - Unreleased`);
added `DriverFeatures.caller_mcp_attach_verification` (`Some(true)` on
`codex-app` and `claude-wire`, `Some(false)` on `agy-acp`, `grok-acp`, and
`zcode-app`, leaving deprecated `DriverCapabilities` booleans and shared
conformance logic untouched); added strict-boolean
`CreateSessionRequest.require_mcp_attach_verification` (default `true`;
omitted -> `true`, explicit JSON `null` or non-boolean -> `400 BAD_REQUEST` on
both HTTP and External Host MCP `dolgorae_session_start`); gated pre-spawn and
post-handshake `Unverified` rejection on `require_mcp_attach_verification`
while keeping `!caps.mcp_injection_supported()`, `403 FORBIDDEN_SCOPE`,
`400 BAD_REQUEST`, `tool_surface`, and observed attach failures fail-closed;
and verified with core, API, MCP, and 5-driver offline tests plus
`check_v2_guards.py` and full `make test`.

### TASK-154: Poll Past Transient macOS Zombie `EPERM` During `PGID` Teardown (`DF-V2-010`)

Status: `COMPLETED`
Depends on: `EPIC-039`.

Result: Raised `PGID_SETTLE_TIMEOUT` from `150 ms` to `300 ms` and replaced
`wait_pgid_empty_async` in-place with compact probe-injection helper
`poll_pgid_until_empty` in `crates/drivers/dolgorae-driver-runtime/src/process.rs`
(`dolgorae-driver-runtime` at `1,998 / 2,000` production lines after
`cargo fmt`, strictly within the `<= 1,998 / 2,000` budget), keeping
`terminate_pgid_async` `SIGKILL` escalation limited to `NotEmpty` and
`run_reaper_loop` unchanged; added 4 unit tests under `process::tests` covering
transient `Unknown -> Empty`, `NotEmpty -> Unknown -> Empty`, persistent
`Unknown` timeout, and delayed-probe deadline exit; removed the 5-second
`DF-V2-010` workaround in `crates/drivers/driver-zcode-app/tests/live_zcode_constraints.rs`;
updated `docs/protocol/drivers-v2.md` (§3b and §7), promoted `DF-V2-010` to
`Promoted Items` in `docs/deferred-feedback/README.md`, added the `CHANGELOG.md`
`Fixed` entry, and verified with `check_v2_guards.py` and full `make test`.

### TASK-155: Relax Interaction Answer `expected_session_revision` OCC (`DF-V2-006`)

Status: `COMPLETED`
Depends on: `EPIC-039`.

Result: Synchronized `docs/specs/README.md` (§7 + §11.4 deprecation attributes),
`docs/protocol/{openapi-v2.yaml,mcp-v2.md}`, `skills/use-dolgorae/SKILL.md`,
`docs/deferred-feedback/README.md` (promoted `DF-V2-006`), and `CHANGELOG.md`
(`Changed` entry); changed `AnswerInteractionRequest.expected_session_revision`
to `Option<u64>` (omission and explicit JSON `null` -> `None`, invalid non-`u64`
inputs -> `400 BAD_REQUEST` on both HTTP and External Host MCP
`dolgorae_interaction_answer`) and CLI `--expected-session-revision` to
`Option<u64>`; updated `validate_interaction_answer_tx` to preserve all five
strict invariants (`Active`, `Pending`, `turn_id`, `session_generation`,
`expected_interaction_revision == session.snapshot.interaction_revision`) while
validating `Some(expected_srev)` against
`stored_interaction_rev <= expected_srev <= session.snapshot.revision`
(`409 SNAPSHOT_CONFLICT` outside that range); kept
`ApprovalPolicy::AutoApproveScoped` (`UserQuestion -> Deny`) and `dolgorae-spi`
untouched; and verified with core, API, MCP, and CLI tests, `check_v2_guards.py`,
and full `make test`.

### TASK-156: Expose Single-Turn Final Result Endpoint and Add `config.template.yaml`

Status: `COMPLETED`
Depends on: `TASK-153` and `TASK-155`.

Result: Synchronized `docs/specs/README.md` (§14.1),
`docs/protocol/{openapi-v2.yaml,mcp-v2.md}`, `skills/use-dolgorae/SKILL.md`,
and `CHANGELOG.md` (`Added` entry); preserved existing status-only turn routes
unchanged under SQLite `SCHEMA_VERSION = 8`; added `TurnResult` and
`TurnAssistantOutput` in `dolgorae-core`, extracted shared
`find_final_assistant_message_tx` in `crates/dolgorae-core/src/store/turns.rs`,
enforced explicit status gating (`completed` and `failed` with
`OUTPUT_SCHEMA_MISMATCH`), capped `structured_output` at `256 KiB` with
`structured_output_omitted`, and implemented conservative
`assistant_output_pruned`; exposed
`GET /v2/sessions/{session_id}/turns/{turn_id}/result` (22nd OpenAPI path /
27th HTTP op), External Host MCP `dolgorae_turn_result` (19th tool, preserving
`ADR-003` D11 omission and `{ spilled: true, artifact, note }` `> 256 KiB`
spill envelope), and CLI `dolgorae session turn-result`; added tracked root
`/config.template.yaml` (`aquarium.repo-config/v1`, portable `isolation_dir`
placeholder) and gitignored `/config.yaml`; and verified with comprehensive
core, API, MCP, CLI E2E, OpenAPI contract, `check_v2_guards.py`, and full
`make test`.

Epic acceptance: all four Tasks (`TASK-153`..`TASK-156`) are `COMPLETED` with
synchronized specs, `ADR-002` §5, `ADR-005` §9, protocol contracts, `SKILL.md`,
`CHANGELOG.md`, and promoted deferred-feedback entries (`DF-V2-006`,
`DF-V2-010`); SQLite `SCHEMA_VERSION` remains `8`; deprecated
`DriverCapabilities` booleans and `~/.dolgorae` defaults remain intact;
`python3 tools/check_v2_guards.py` passes all line budgets
(`dolgorae-driver-runtime <= 1,998 / 2,000` after `cargo fmt`, core group
`<= 22,000`, each `driver-* <= 5,000`) and banned-term checks; and full
`make test` passes inside isolated temporary homes without mutating
`~/.dolgorae` or `~/.local/bin/dolgorae`.

Result: accepted by Master after exact-HEAD `make test` (`e94dffa`, `0`
failures, `CORE GROUP 20,710 / 22,000`, `dolgorae-driver-runtime 1,998 / 2,000`,
`driver-zcode-app 4,126 / 5,000`, `SCHEMA_VERSION = 8`), whole-Epic
`herdr-review(claude, opus, xhigh)` `APPROVE`, and isolated live macOS
verification across all five Tier-1 providers (`live_zcode_01` passing in
`20.63 s` within the `300 ms` `PGID` settle window without the 5-second
workaround; opt-in `require_mcp_attach_verification: false` caller stdio MCP
execution with `AQUARIUM_CONTEXT` injection on `zcode-app`, `grok-acp`, and
`agy-acp`; fail-closed broken MCP rejection on `claude-wire`; live interactive
approval answer omitting `--expected-session-revision` under `irev < srev` on
`claude-wire`; native `structured_output` `turn-result` on `codex-app`; and
`exit_proof.pgid_empty == "empty"` across all five providers).

## EPIC-041: Test Pyramid Optimization and Testability Hardening

Status: `COMPLETED`
Depends on: `EPIC-040`.

Goal: Eliminate duplicate target execution, cross-stage feature-split
recompilation, repeated subprocess/bundle setup, fragile prose/source/indentation
matching tests, pipe-buffer deadlock hazards, and post-failure diagnostic loss
across the 11-crate workspace while opening narrow, zero-behavior-change
production testability seams and aligning a zero-overlap two-tier `Makefile` and
`.gaori/tester.yaml` pipeline: routine development/task gate `make test`
(`test-prepare -> test-unit -> test-int -> test-e2e` [`test-e2e-system`]) and
exclusive closeout/release gate `make test-deploy` (`test-deploy-unit ->
test-deploy-int -> test-deploy-e2e` [`test-deploy-e2e-system`]). `unit`
(`test-unit`, `test-deploy-unit`) and `int` (`test-int`, `test-deploy-int`)
never use the network or communicate with external services/LLMs, whereas `e2e`
(`test-e2e`, `test-deploy-e2e`) runs essential lightweight system E2E checks in
`test-e2e` and places heavy multi-driver matrices and real external provider
CLI/LLM E2E verification in `test-deploy-e2e` (without an `offline`/`online`
target split). External CLI flags, terminal ANSI rendering, and exit codes (`0`,
`1`, `2`), UDS HTTP/1.1 22-path / 27-operation OpenAPI routes, stdio MCP tool
contracts, live daemon `probe()` / runtime semantics, SQLite
`SCHEMA_VERSION = 8`, `~/.dolgorae` home defaults, deprecated
`DriverCapabilities` booleans (`EPIC-033`), and mechanical production line
budgets (`CORE GROUP <= 22,000`, `dolgorae-driver-runtime <= 2,000`, each
`driver-* <= 5,000`) remain strictly preserved. Quantitative wall-clock timing
gates (`p95`/`p50`, hard second limits, or `%` speedup assertions) are
forbidden.

### TASK-157: Align Unified-`--workspace` Two-Tier `Makefile` and `gaori` Pipeline (`test` & `test-deploy`), Tier Heavy/Live E2E Targets, and Harden `test-prepare` Static Guards

Status: `COMPLETED`
Depends on: `EPIC-040`.

Result: Aligned `Makefile` and `.gaori/tester.yaml` (`version: 2`, stdlib
`python3`, zero `.venv` hardcoding, all 12 commands) to unified-`--workspace`
sequential `make test` (`test-prepare -> test-unit -> test-int -> test-e2e`) and
exclusive `make test-deploy` (`test-deploy-unit -> test-deploy-int ->
test-deploy-e2e`), with all 8 `dolgorae-core` integration tests in
`CORE_INT_TESTS`, legacy driver targets retained in `DRIVER_INT_TESTS` until
`TASK-161`, and `live_*_constraints` excluded from `int`. Tiered the 2 heavy
offline parity suites in `activity_status_parity.rs` to `#[ignore =
"deploy-tier"]` (`deploy_*`), moved the 3 Stage-1 live smoke tests into
`live_{codex,claude,agy}_constraints.rs`, renamed all 29 live provider tests to
`deploy_live_*` with fail-closed `DOLGORAE_LIVE_SMOKE=1` assertions (including
`live_zcode_constraints.rs::is_live_child`), synced child `--exact` filters
(`live_claude_constraints.rs` with `"1 passed"` check, `live_grok_constraints.rs`,
and all 5 `is_live_child` callsites), and aligned `codex`/`claude`/`agy`/`grok`
live version checks to `dolgorae_driver_runtime::is_version_qualified` (retaining
`"0.18.4"` in `live_zcode_constraints.rs` per `ADR-005`). Added the 5 mechanical
static guards and unit tests to `tools/check_v2_guards.py` and
`tools/test_check_v2_guards.py` (`18/18` ok) and removed the 3 fragile
source/config string-matching blocks from `dolgorae-core/src/lib.rs`,
`dolgorae-mcp/tests/mcp_integration.rs`, and `dolgorae-cli/tests/cli_e2e.rs`.
Verified `fmt`, `clippy -D warnings`, `check_v2_guards.py` (all budgets
unchanged: `CORE GROUP 20,710 / 22,000`, `dolgorae-driver-runtime 1,998 / 2,000`),
zero `Compiling` lines after `cargo test --workspace --no-run` across the
passing non-live stages (`test-unit`, `test-int`, `test-e2e-system`,
`test-deploy-unit`, `test-deploy-int`, and non-live `deploy_*` in
`test-deploy-e2e-system`), `29` listed `deploy_live_*` tests, and fail-closed
panic when `DOLGORAE_LIVE_SMOKE` is unset (real external CLI/LLM execution
deferred to authorized `TASK-162` closeout `make test-deploy`).

### TASK-158: Implement Shared `dolgorae-spi` `test-support` Doubles (`FakeDriver` & `FaultStub`) and Short-Path Failure-Preserving `TestTempDir`

Status: `COMPLETED`
Depends on: `TASK-157`.

Result: Added `[features] test-support = []` and `[dev-dependencies] tokio` to
`crates/dolgorae-spi/Cargo.toml` (zero self `dev-dependency`), wired
`dolgorae-spi` (`features = ["test-support"]`) under
`crates/dolgorae-core/Cargo.toml` `[dev-dependencies]`, declared
`#[cfg(feature = "test-support")] pub mod test_support;` in
`crates/dolgorae-spi/src/lib.rs`, and implemented provider-neutral
`crates/dolgorae-spi/src/test_support.rs` (starting with
`#![cfg(feature = "test-support")]` on line 1, `0` prod lines counted, `0`
banned terms outside `#[cfg(test)]`) exposing stateful `FakeDriver`,
`FakeSessionHandle`, `TurnScript` / `ScriptedFollowUp`, `watch`-based async
observers, `FaultStub` / `FaultError`, and Unix short-path
(`/tmp/dgt-<label>-<pid>-<seq>`, `< 104`-byte macOS `AF_UNIX` `SUN_LEN`)
failure-preserving `TestTempDir` (retaining directories with stderr diagnostics
on panic, `keep()`, or `DOLGORAE_TEST_KEEP_ARTIFACTS=1`, cleaning up on pass).
Verified `fmt`, `clippy -D warnings`, `check_v2_guards.py` (`dolgorae-spi`
unchanged at `2,463` prod lines, `CORE GROUP 20,710 / 22,000`,
`dolgorae-driver-runtime 1,998 / 2,000`), standalone
`cargo test -p dolgorae-spi --lib --features test-support` (`21 passed` after
review `local-settle` fixes for turn reservation during hang, `AutoDeny`
decision ID, shared monotonic turn IDs across resume, already-closed `close()`
observer wake-up, `trigger_eof` / `finish_turn` interaction ordering,
per-session event serialization, `InvalidConfig` alignment, and lossy log
reads), unified `make test-unit` (pre-settle `dolgorae-spi`: `18 passed`;
non-`test_support.rs` bytes unchanged), full `make test` (pre-settle), and
clean `/tmp/dgt-*`.

### TASK-159: Open Narrow Production Testability Seams (Async CLI Exit-Code-Preserving I/O & `CliEnv` Seam, API `build_app_router`, and Targeted `test-support` Driver Timing Builders)

Status: `COMPLETED`
Depends on: `TASK-157`.

Result: Added `pub(crate) enum CliEnv` (`Os`, `#[cfg(test)] Map`),
`pub(crate) enum ClapErrorOutput` (`Native`, `#[cfg(test)] Plain`,
`#[cfg(test)] Ansi`), and `pub(crate) async fn run_cli_with_io(...) -> i32`
inside `dolgorae-cli` (`src/{main.rs,commands.rs}`, retaining the single
`[[bin]]` crate with zero added test binaries, routing stdout/stderr through
explicit writers, keeping `clap::Error::print()` on `ClapErrorOutput::Native`
so per-stream TTY detection and `NO_COLOR`/`CLICOLOR_FORCE`/`CLICOLOR`/`TERM`
remain untouched, preserving exit codes `0`/`1`/`2`, and keeping
`Command::Mcp` live stdio on `McpServer::run_stdio`), exposed and re-exported
`dolgorae_api::build_app_router` (leaving `BoundUdsServer` and `LOCAL_PEERCRED`
untouched, with in-process `/v2/health` `oneshot` test), added
`[features] test-support = []` + dev self-dependency to
`driver-grok-acp/Cargo.toml` and `#[cfg(feature = "test-support")]` timing
builders `GrokAcpDriver::with_resume_retry_backoff` and
`ZcodeAppDriver::with_close_limit` (zero `probe()` cache, defaults unchanged,
exercised in `grok_constraints.rs` and `session_protocol.rs`), added the 3
`#[ignore = "deploy-tier"]` stress unit tests to `test-deploy-unit` (`probe.rs`,
`framing.rs` `#[cfg(test)]` only, and `schema.rs`), and updated
`docs/architecture/README.md` (`driver-grok-acp` `test-support`). Verified
`fmt`, `clippy -D warnings`, `check_v2_guards.py` (`CORE GROUP <= 22,000`,
`dolgorae-driver-runtime 1,998 / 2,000` [`+0` prod lines], all `driver-* <=
5,000`), post-settle `dolgorae-cli --bin dolgorae` unit tests (including
UDS-error exit code `1`), pre-settle full `make test` and `make test-deploy-unit`
(`3/3` passed; non-CLI/doc bytes unchanged), and clean `/tmp/dgt-*`.

### TASK-160: Migrate `dolgorae-core`, `dolgorae-api`, and `dolgorae-mcp` Tests to `FakeDriver`, Structured OpenAPI Router Verification, and `test-deploy-int` Heavy Tiering

Status: `COMPLETED`
Depends on: `TASK-158` and `TASK-159`.

Result: Wired `dolgorae-spi` (`features = ["test-support"]`) under
`[dev-dependencies]` of `dolgorae-api` and `dolgorae-mcp` and `serde_yaml_ng`
under `dolgorae-api` `[dev-dependencies]`; replaced all 5 bespoke `impl
AgentDriver` structs in `api_integration.rs`, all 3 in `mcp_integration.rs`,
and `CaptureDriver` in `inline_instructions_tests.rs` with `FakeDriver` /
`FaultStub` / `TurnScript` (`0` `impl AgentDriver` remaining in `api`/`mcp`
tests; `9` bespoke drivers retained across `7` core test files for specialized
race-hook, fault-injection, or config-mutation behavior); migrated local
`TempDir` helpers across all 8 `dolgorae-core` integration targets,
`api_integration.rs`, and `mcp_integration.rs` to short-path failure-preserving
`TestTempDir`; replaced the indentation OpenAPI parser in `api_integration.rs`
with `serde_yaml_ng` AST validation (`22` paths, `27` operations, unique
`operationId`s, recursive `#/components/...` `$ref` resolution with RFC 6901
unescaping), in-process `tower::ServiceExt::oneshot` probes against
`dolgorae_api::build_app_router`, and negative controls for unresolved `$ref`
and unmounted `(path, method)`; replaced fixed pre-assertion `sleep` waits
(`api_integration.rs`, `mcp_integration.rs`, and 6 waits in
`core_engine_tests.rs`) with deterministic polling/SQLite event waits; added
`core_config_home_dir_isolates_roles_store_and_artifacts`; and tiered the 5
heavy soak tests into `#[ignore = "deploy-tier"] fn deploy_*`
(`test-deploy-int`, zero network) with fast counterparts kept in `test-int`.
Verified `fmt`, `clippy -D warnings`, `check_v2_guards.py` (production line
counts unchanged: `CORE GROUP 20,935 / 22,000`, `dolgorae-driver-runtime
1,998 / 2,000`), full `make test`, `make test-deploy-int` (`5/5` passed), and
clean `/tmp/dgt-*`.

### TASK-161: Consolidate 5-Driver Test Suites (In-Memory `OnceLock` Fake ZCode Template, Retire 8 Redundant Stage-1 & `*_runtime_env` Binaries, Tier 6 Sabotage Subprocess Suites to `test-deploy-int`)

Status: `COMPLETED`
Depends on: `TASK-158` and `TASK-159`.

Result: Wired `dolgorae-spi` (`features = ["test-support"]`) under
`[dev-dependencies]` of all 5 `driver-*` crates; migrated all unique wire, env,
mode, and constraint assertions per Dossier §4.4.1 into
`<driver>_constraints.rs` and `src/{protocol.rs,translate.rs}` (`#[cfg(test)]`),
including `local-settle` restorations for Codex reply wires & `grantRoot`
escape (`H1`/`H2`), Agy inherited `GOOGLE_GENAI_USE_VERTEXAI` (`M1`), Agy/Grok
concurrent `session/close` RPC counts & Agy unsupported `resume` (`M2`), Agy
role instructions/schema/model/attachment (`M3`), Claude seeded parent-env
billing/cloud stripping (`M4`), Codex `turn/start` fields & Claude late
session-ID update (`M5`), Agy/Grok live version precedence & `qualified == true`
(`M6`), and token-usage mapping unit assertions (`L1`); retired the 8
redundant Stage-1 and `*_runtime_env.rs` test binaries (reducing workspace test
binaries from `48` to `40`: `10 [lib] + 1 [[bin]] + 29 [[test]]`) and trimmed
`Makefile` `DRIVER_INT_TESTS` to the final 8 targets; tiered all 6
sabotaged-subprocess negative-control suites into `#[ignore = "deploy-tier"]`
(`test-deploy-int`, zero network) while keeping all 18 positive conformance
scenarios on all 5 drivers in `test-int`; implemented in-memory
`OnceLock<FakeZcodeTemplate>` in
`crates/drivers/driver-zcode-app/tests/support/mod.rs` (running
`make_fake_install.py` once per binary, deleting the staging dir immediately,
and materializing isolated per-test copies into `TestTempDir`); and migrated
driver suites (including `live_*_constraints.rs`) to `TestTempDir` while
keeping `run_seeded_env_subtest` intact (`0` lines touched in
`dolgorae-driver-runtime`, preserving `1,998 / 2,000`). Verified `fmt`,
`clippy -D warnings`, `check_v2_guards.py` (`CORE GROUP 20,935 / 22,000`,
`dolgorae-driver-runtime 1,998 / 2,000`, `driver-claude-wire 2,201 / 5,000`
[+1 blank separator line before new `#[cfg(test)]`], all other drivers
unchanged), post-settle standalone tests for `codex`/`claude`/`agy`/`grok`
(`--lib --test *_constraints`), pre-settle full `make test`,
`make test-deploy-int` (`11/11` passed), standalone `driver-zcode-app --tests`,
`28` listed driver `deploy_live_*` tests, and clean `/tmp/dgt-*`.

### TASK-162: Rebalance `dolgorae-cli` Pyramid (Async In-Process CLI Suite, `test-e2e-system`, and `test-deploy-e2e`), Harden `DaemonHarness` Diagnostics, and Execute Cold `test` + `test-deploy` Closeout Audit

Status: `COMPLETED`
Depends on: `TASK-160` and `TASK-161`.

Result: Wired `dolgorae-spi` (`features = ["test-support"]`) under
`[dev-dependencies]` of `crates/dolgorae-cli/Cargo.toml`; migrated all 8 Dossier
§4.4.2 CLI unit suites in-process into
`crates/dolgorae-cli/src/{main.rs,commands.rs}` `#[cfg(test)]` using
`run_cli_with_io` + `CliEnv` + `InProcessDaemon` (`0` added Cargo test
binaries, `0` `std::env` mutation, `0` network calls); added shared
`crates/dolgorae-cli/tests/support/mod.rs` (`DaemonHarness` with background
`stderr` draining to `<home>/daemon-stderr.log`, raw stdlib UDS `/v2/health`
readiness polling, `self.pid()`-first `stop_sigterm`, short-path
failure-preserving `TestTempDir`, and in-memory `OnceLock<FakeZcodeTemplate>`);
refactored `cli_e2e.rs` and `activity_status_parity.rs` onto `mod support;`,
keeping the 4 essential lightweight full-binary system E2E checks (including
real-binary `mcp --scoped --mailbox-profile self-only` 2-tool verification and
daemon-only `driver list` env isolation) plus
`daemon_harness_preserves_state_db_and_stderr_log_on_panic` (verifying
`state.db`, `daemon-stderr.log`, and `wire.jsonl`) in `test-e2e-system`; tiered
`deploy_five_driver_denial_and_post_denial_schema_mismatch_matrix` into
`test-deploy-e2e-system` alongside the 2 `activity_status_parity.rs` offline
matrices and 29 `deploy_live_*` tests; fixed the pre-existing isolated-`HOME`
bug in `deploy_live_five_driver_activity_status_parity` and added
`non_persistent_history: { value: true, required: true }` for `codex-app` and
`claude-wire` (`agy-acp`, `grok-acp`, and `zcode-app` have no non-persistent
history mode; all 5 CLIs use real `HOME` to read existing logins while
`DOLGORAE_HOME`, `DOLGORAE_SOCKET`, and `workspace` stay isolated in
`TestTempDir`); synced stale future-tense phrasing in `AGENTS.md` and
`README.md`; and resolved all 3 live E2E failures found during closeout (per
Master's decision after `herdr-review` ordinal 1): (1) `agy_02`:
`driver-agy-acp/src/launch.rs` preserves `mid` on empty `{}` `session/set_mode`
ACK (`.or(Some(mid))`, `+0` prod lines, covered by `FAKE_AGY_EMPTY_SET_MODE_RES=1`
in `agy_constraints.rs`); (2) `grok_02`: `driver-grok-acp/src/launch.rs` raises
`CLOSE_GRACE` (`500ms -> 2s`) and `held_by_other_process` resume retries
(`5 -> 60` × `500ms` = `30s`, matching `docs/protocol/drivers-v2.md:697`,
exhaustion fixture updated to `61` in `grok_constraints.rs`); (3) `grok_03`:
`live_grok_constraints.rs` asserts `provider_policy == Some("ask")`, zero
successful write `ToolActivity`, and either `FileChangeApproval` auto-denial
or `ask`-mode read-only refusal.

Verification: `make test-prepare` PASS (`fmt`, `clippy --workspace --all-targets
-- -D warnings`, `python3 tools/check_v2_guards.py`: `CORE GROUP 20,936 /
22,000`, `dolgorae-driver-runtime 1,998 / 2,000`, `driver-agy-acp 2,197 /
5,000`, `driver-claude-wire 2,201 / 5,000`, `driver-codex-app 2,012 / 5,000`,
`driver-grok-acp 2,216 / 5,000`, `driver-zcode-app 4,139 / 5,000`); `40`
workspace test binaries (`10 [lib] + 1 [[bin]] + 29 [[test]]`, `0` cross-stage
`Compiling` lines across `make test` after `cargo test --workspace --no-run`);
`make test-unit` (`204` Rust + `18` Python), `make test-int` (`233` runner
passes incl. self-reexec subtests, `0` failed, `11` ignored), and
`make test-e2e-system` (`5 passed; 1 ignored` in `cli_e2e.rs`, `2.91s`) passed on
settled `dolgorae-cli` tree; post-driver-fix offline `agy_constraints`,
`grok_constraints`, all 5 `conformance`, and all 6 `deploy_*` sabotage negative
controls passed cleanly. Deploy-tier: `make test-deploy-unit` (`3/3`, `0.85s`),
`make test-deploy-int` (`11/11`, `9.99s` prior + `6/6` driver negative controls
re-verified post-fix), non-live `test-deploy-e2e-system` (`3/3`, `22.27s`), and
`DOLGORAE_LIVE_SMOKE=1` live E2E **`29 / 29` PASS** (`25` unchanged prior
passes + `4` fresh targeted post-fix passes: `agy_02` `35.83s`, `grok_02`
`119.34s`, `grok_03` `35.17s`, `deploy_live_five_driver_activity_status_parity`
`73.87s` with `non_persistent_history`). Observed host CLI
`(version, qualified)` tuples: `codex-app` `("codex-cli 0.179.0", false)` vs
`["0.172.0"]` (`6/6`), `claude-wire` `("2.1.356 (Claude Code)", false)` vs
`["2.1.339"]` (`6/6`), `agy-acp` `("1.6.2", false)` vs `["1.5.25"]` (`6/6`),
`grok-acp` `("2.0.21", true)` vs `["2.0.21"]` (`5/5`), `zcode-app`
`("0.18.4", true)` vs `["0.18.4"]` (`5/5`), and 5-driver live parity (`1/1`).
Clean `/tmp/dgt-*` (`0` residue). `CHANGELOG.md`: `intentional no-note`.

Epic acceptance: all six Tasks (`TASK-157`..`TASK-162`) are `COMPLETED` with
100% traceability coverage, zero public CLI/UDS HTTP/MCP contract changes and
zero live daemon runtime behavior changes outside the two Master-approved
driver live-closeout fixes in `TASK-162` (`driver-grok-acp` `CLOSE_GRACE` `2s`
+ `60x500ms` resume retries; `driver-agy-acp` empty `session/set_mode` ACK
fallback), SQLite `SCHEMA_VERSION = 8` unchanged, `python3 tools/check_v2_guards.py`
passing all budgets (`CORE GROUP <= 22,000`, `dolgorae-driver-runtime <= 2,000`,
each `driver-* <= 5,000`), layer-level target-partition, and `#[ignore]`
`deploy_*`/`deploy_live_*` layer-isolation checks, `.gaori/tester.yaml` and
`Makefile` running unified-`--workspace` sequential `make test` and exclusive
closeout/release `make test-deploy` without overlap, `test-offline` aliasing, or
`.venv` assumptions, and zero quantitative wall-clock timing gates.

Canonical Outcomes:
- **Two-tier zero-overlap pipeline**: `Makefile` and `.gaori/tester.yaml`
  (`version: 2`, stdlib `python3`, zero `.venv`) run unified-`--workspace`
  sequential `make test` (`test-prepare -> test-unit -> test-int ->
  test-e2e-system`) and exclusive `make test-deploy` (`test-deploy-unit ->
  test-deploy-int -> test-deploy-e2e-system`) with `0` cross-stage `Compiling`
  lines after `cargo test --workspace --no-run`, network-free `unit`/`int`, and
  fail-closed `DOLGORAE_LIVE_SMOKE=1` gating for all `29` `deploy_live_*` tests.
- **Shared doubles & narrow seams**: `dolgorae-spi` `feature = "test-support"`
  provides `FakeDriver`, `FaultStub`, `TurnScript`, and short-path
  failure-preserving `TestTempDir` (line-1 `#![cfg(feature = "test-support")]`);
  `dolgorae-cli` exposes async `run_cli_with_io` + `CliEnv` inside its single
  `[[bin]]` target; `dolgorae-api` exposes `build_app_router`; `driver-grok-acp`
  and `driver-zcode-app` add targeted `test-support` timing overrides (`0`
  `probe()` cache, `dolgorae-driver-runtime` untouched at `1,998 / 2,000`).
- **Consolidated suite & diagnostics**: `8` redundant driver test binaries
  retired (`48 -> 40` workspace test binaries: `10 [lib] + 1 [[bin]] + 29
  [[test]]`), OpenAPI validated via `serde_yaml_ng` AST + `build_app_router`
  `oneshot`, 5 mechanical static guards added in `tools/check_v2_guards.py`
  replacing prose/source/indentation matching checks, shared `DaemonHarness`
  drains `stderr` to `<home>/daemon-stderr.log` with `/v2/health` readiness
  polling and panic artifact retention, and `OnceLock<FakeZcodeTemplate>`
  materializes isolated per-test bundles in pure Rust.
- **Closeout driver fixes (`TASK-162`)**: `driver-agy-acp` preserves `mid` on
  empty `{}` `session/set_mode` ACK (`.or(Some(mid))`); `driver-grok-acp` sets
  `CLOSE_GRACE = 2s` and `MAX_RESUME_RETRIES = 60` (`60x500ms / 30s`), synced
  across `docs/protocol/drivers-v2.md` and
  `docs/protocol/provider-differences.md`; `deploy_live_five_driver_activity_status_parity`
  requests `non_persistent_history` for `codex-app` and `claude-wire`.

Result: accepted by Master at `epic-master-acceptance` (including `M4` combined
live E2E evidence) across commits `4564293` (`TASK-157`), `479a126`
(`TASK-158`), `0d4c4bc` (`TASK-159`), `f960585` (`TASK-160`), `3bd8c31`
(`TASK-161`), `73a15e2` (`TASK-162`), and `e3ff4ac` (`M1`–`M3`/`L4` validation
remediation). Verified `make test-prepare` (`fmt`, `clippy -D warnings`,
`check_v2_guards.py`: `CORE GROUP 20,936 / 22,000`, `dolgorae-driver-runtime
1,998 / 2,000`, `driver-agy-acp 2,197`, `driver-claude-wire 2,201`,
`driver-codex-app 2,012`, `driver-grok-acp 2,216`, `driver-zcode-app 4,139`),
`make test` (`test-unit` `204` Rust + `18` Python, `test-int` `233` runner
passes, `test-e2e-system` `5` passed, `0` cross-stage `Compiling` lines),
non-live `make test-deploy` (`17/17`: `3` unit + `11` int + `3` e2e), combined
`DOLGORAE_LIVE_SMOKE=1` live E2E (`29/29` PASS: `grok_03` fresh on `e3ff4ac`
tree, `agy_02`/`grok_02`/5-driver live parity post-fix on `73a15e2`, `25` prior
passes), `EE.EPIC-041.continuous` `PASS`, Whole-Epic `herdr-review(claude opus
high)` remediated via `e3ff4ac` (`M1`–`M3`, `L4`), and clean `/tmp/dgt-*`.
Single-consumer work dossier retired during closeout; `CHANGELOG.md`:
`intentional no-note`.

## EPIC-042: Phase 1 Operational Containment, ZCode Diagnostics, and Smart MCP Defaults

Status: `COMPLETED`
Depends on: `EPIC-041`.

Goal: Deliver the Sync Window 1 (`M-04A`, target release `dolgorae v0.2.1`)
Phase 1 P0 operational usability, ZCode debuggability and `0.18.x` patch
resilience, and smart caller-MCP defaults codified in `ADR-006`:

1. Scope child-process environment scrubbing across `dolgorae-driver-runtime`
   and all five Tier-1 drivers strictly to each provider's own authentication
   and endpoint override variables (plus `DOLGORAE_ACTOR_TOKEN` removal,
   `DOLGORAE_*` override blocking, and the `EPIC-036` `AQUARIUM_CONTEXT`
   set-or-remove rule), keeping `dolgorae-driver-runtime` within its `<= 2,000`
   production-line budget without adding a `SessionConstraints.env_isolation`
   wire field.
2. Restore actionable all-secret-redacted app-server `stderr` (keeping
   `decrypt.rs` helper errors fixed-text allowlisted) and error diagnostics in
   `driver-zcode-app`, cache verified bundle `codesign` checks by content-hashed
   bundle fingerprint in memory, refuse `enc:v2:os:` macOS Keychain decryption
   fail closed on every credential resolution when `DOLGORAE_ZCODE_BIN`
   overrides the bundle launcher, relax `ToolList::Deny` version gating from
   exact `"0.18.4"` to strict 3-part SemVer `>= 0.18.4, < 0.19.0` (recording
   `0.18.x` built-in tool-catalog stability as an explicit residual across
   patch-compatible denylist sessions, adding a secondary `toolCount` excess
   check strictly when `uses_denylist && is_enforced && mcp_servers.is_empty()`,
   and noting that non-empty `mcp_servers` disables even that count check), and
   restrict `/rewind` and `/fork` refusal to read-only,
   `write_scope`-constrained, or `read_roots`-constrained sessions.
3. Change `CreateSessionRequest.require_mcp_attach_verification` to a
   capability-aware `Option<bool>` smart default, restore 1:1
   `SessionSnapshot.context_refs` parity on MCP tool results (`ADR-006`
   Decision 4, amending `ADR-003` D11/R3-17 while preserving D11 on
   Dolgorae-authored inputs/requests and disclosing provider-CLI forwarding on
   Scoped Actor MCP results), and restore non-secret observed
   length/count/exact-JSON-number diagnostics on core JSON Schema validation
   failures.

Scope firewalls: `EPIC-033` (deprecated `DriverCapabilities` booleans),
`expected_session_revision` (separately gated on released Gul stopping
transmission per `docs/specs/README.md` §7 / `openapi-v2.yaml`), `EPIC-032`,
and `EPIC-037` stay `PLANNED` / intact; the fixed `~/.dolgorae` default home and
SQLite `SCHEMA_VERSION = 8` stay unchanged; Wave 4A (`dolgorae v0.3.0`) and
`INIT-003` (`v0.4.0`) refactors stay out of scope; and host binary installation
(`~/.local/bin/dolgorae`), `cargo clean`, and release tagging stay excluded
until `M-04B`.

### TASK-163: Scope Child-Process Environment Scrubbing to Provider Auth Overrides Across Shared Runtime and All Five Drivers

Status: `COMPLETED`
Depends on: `EPIC-041`.

Remove zero-caller `ChildEnvPolicy::apply_to_std`, `DENIED_API_KEY_ENV_VARS`,
and `is_denied_api_key_env` from `dolgorae-driver-runtime` (`env.rs` and
`lib.rs` re-exports), keeping universal `DOLGORAE_ACTOR_TOKEN` and inherited
`AQUARIUM_CONTEXT` removal plus `DOLGORAE_*` override blocking in
`ChildEnvPolicy` while reclaiming runtime production-line headroom below
`2,000` lines and retiring `DRIVER_RUNTIME_EXEMPT_PATTERN` (`\bCLAUDE_API_KEY\b`)
in `tools/check_v2_guards.py` and `tools/test_check_v2_guards.py`. Move
provider auth/endpoint override denylists into each owning driver across
`probe()`, pre-session auth helpers, `start_session()`, and `resume_session()`
(`codex-app`: `OPENAI_API_KEY`; `claude-wire`: `ANTHROPIC_API_KEY`,
`CLAUDE_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`,
`CLAUDE_CODE_USE_VERTEX`, `CLAUDE_CODE_USE_FOUNDRY`; `agy-acp`:
`GEMINI_API_KEY`, `GOOGLE_API_KEY`, `GOOGLE_GENAI_USE_VERTEXAI`; `grok-acp`:
`XAI_API_KEY`, `CURSOR_API_KEY`; `zcode-app`: `ZCODE_*`, `ZAI_*` variables
containing `_OAUTH_` or ending in `_BASE_URL`, and `BIGMODEL_*_BASE_URL`, while
preserving `NODE_OPTIONS`, `VERCEL_OIDC_TOKEN`, `AI_GATEWAY_API_KEY`,
`ZAI_API_KEY`, `GLM_API_KEY`, `BIGMODEL_API_KEY`, and unrelated provider keys,
and keeping `decrypt.rs` on `env_clear()`). Update shared conformance Scenario
02 (`dolgorae-driver-runtime/src/conformance/`, free of banned provider terms)
and per-driver/CLI tests (including deploy-tier `live_*_constraints.rs` tests
that previously asserted preserved foreign API keys or `NODE_OPTIONS` were
stripped) to assert both own-override removal and foreign-key/runtime-variable
preservation, and synchronize `docs/protocol/drivers-v2.md`,
`docs/protocol/provider-differences.md`, and `skills/use-dolgorae/SKILL.md`.

Verification: `python3 tools/check_v2_guards.py` passes with
`DRIVER_RUNTIME_EXEMPT_PATTERN` retired and `dolgorae-driver-runtime` strictly
below `2,000` production lines; all five drivers pass updated conformance
Scenario 02 and driver constraint/E2E tests proving own auth overrides,
`DOLGORAE_ACTOR_TOKEN`, and inherited `AQUARIUM_CONTEXT` are stripped while
unrelated provider API keys and developer runtime variables survive; `make test`
passes.

### TASK-164: Restore `driver-zcode-app` Redacted `stderr` Diagnostics, Rolling Key Scrubbing, Fingerprint-Cached `codesign`, `0.18.x` Patch Resilience, and Scoped `/rewind` and `/fork` Guard

Status: `COMPLETED`
Depends on: `EPIC-041`.

Replace `discard_stderr` in `driver-zcode-app/src/launch.rs` with bounded
newline-framed app-server `stderr` tail capture (`<= 8 KiB`, discarding lines
exceeding `64 KiB` or text whose safe redaction cannot be assured whole)
scrubbed (`"<redacted>"`) against all session secrets (active and dropped
`PlanKey` values, `DOLGORAE_ACTOR_TOKEN`, and all non-empty
`spec.mcp_servers[*].env` values including multi-line line components and
JSON-escaped string forms), while keeping `decrypt.rs` helper failures
strictly fixed-text allowlisted (never forwarding raw helper `stderr` or
`stdout` because no `PlanKey` exists yet on initial decryption failure).
Replace permanent `dropped_one` / `WITHHELD` error censorship and `"unknown"`
error-code clobbering in `redaction.rs` with a bounded, deduplicated, zeroizing
rolling key history in `KeyHolder` (up to 8 distinct rejected keys retained
solely for redaction until session close) so `clean_error`, `scrub_payload`,
`scrub_event`, and app-server `stderr` redaction scrub exact active and
previously dropped `PlanKey` substrings while preserving provider error messages
and codes. Cache successful `/usr/bin/codesign --verify --strict` checks in
memory on `ZcodeAppDriver` keyed by a content-hashed `BundleFingerprint`
(canonical `bundle.root` plus content SHA-256 digests of `executable`,
`catalog`, `keyring_module`, and `zcode.cjs`) shared across `probe()`,
`start_session()`, and `resume_session()`, adding a fake `keyring_module` to
`tests/make_fake_install.py` and a `test-support` countable verifier seam on
`SignatureCheck`. Preserve `allow_keychain = install.command.is_from_bundle()`
on `CredentialSource` and fail closed inside `read_key()` on every credential
resolution (start, resume, and mid-session `resolve_again()` re-authentication)
with `DriverErrorKind::Auth` (`native_code = "override_keychain_disallowed"`)
whenever `DOLGORAE_ZCODE_BIN` is active and credentials require `enc:v2:os:`
macOS Keychain decryption (preserving plaintext test credentials for offline
`FakeInstall` fixtures, with zero bypass environment variable). Relax
`constraints.rs` `ToolList::Deny` characterization from exact `"0.18.4"` to
strict 3-part SemVer `>= 0.18.4, < 0.19.0` (rejecting pre-release and build
suffixes), record `0.18.x` built-in tool-catalog stability as an explicit
bounded residual across all patch-compatible `ToolList::Deny` sessions (noting
that non-empty `mcp_servers` additionally prevents count checking), enforce
`toolCount <= remaining.len()` as a secondary observed-excess check strictly
when `uses_denylist && is_enforced && spec.mcp_servers.is_empty()` (preserving
non-isolated optional sessions with user plugins/ambient MCP tools as
`"unverified"`), restrict `/rewind` and `/fork` prompt and role-instruction
refusal in `session.rs` to sessions where `is_read_only`, `write_scope`, or
non-empty `read_roots` is active, update deploy-tier
`tests/live_zcode_constraints.rs` (distinguishing live-verified version from
`0.18.x` compatibility range), and synchronize `docs/protocol/drivers-v2.md`,
`docs/protocol/provider-differences.md`, and `skills/use-dolgorae/SKILL.md`.

Verification: canary-secret unit and integration tests prove zero leakage of
active/dropped `PlanKey`, `DOLGORAE_ACTOR_TOKEN`, or caller
`mcp_servers[*].env` secrets (including multi-line and JSON-escaped values)
across app-server `stderr` (including handshake failure, unexpected EOF, and
`> 64 KiB` lines), JSON-RPC errors, helper failures (including empty stdout +
secret-only stderr), and normalized events while preserving non-secret
diagnostics after key rotation; content-hashed fingerprint cache tests (using
fake `keyring_module` and countable verifier seam) prove redundant `codesign`
spawns are skipped for an unchanged bundle and re-run on same-metadata content
tampering and invalidated on failed re-check; `DOLGORAE_ZCODE_BIN` +
`enc:v2:os:` fails closed with `DriverErrorKind::Auth`
(`native_code == Some("override_keychain_disallowed")`) on start, resume, and
mid-session `resolve_again()` re-authentication while plaintext fake runs pass;
`0.18.5` satisfies `ToolList::Deny` (with secondary `toolCount` check strictly
when `uses_denylist && is_enforced && spec.mcp_servers.is_empty()`, plus a
regression test confirming a non-isolated optional session with plugin tool
`mcp__node_repl__js` succeeds as `"unverified"`) while `0.18.3`, `0.19.0`, and
`0.18.5-beta.1` do not; `/rewind` and `/fork` succeed on unconstrained `workspace_write` sessions (empty `read_roots`)
and fail with `DriverError::Unsupported` when `read_only`, `write_scope`, or
workspace-overlapping `read_roots` is set (both role instructions and turns);
`make test` passes.

### TASK-165: Adopt Smart Async MCP Attach Default, Restore MCP `context_refs` Parity and Schema Bounds Diagnostics, and Close Out `EPIC-042` Verification

Status: `COMPLETED`
Depends on: `TASK-163` and `TASK-164`.

Change `CreateSessionRequest.require_mcp_attach_verification` to `Option<bool>`
across `dolgorae-core`, `dolgorae-mcp` (`dolgorae_session_start`), and
`dolgorae-cli` (`None`), resolving both field omission and explicit JSON `null`
to `driver.supports_caller_mcp_attach_verification()` (`true` on `codex-app`
and `claude-wire`; `false` with `effective_settings.mcp_servers.evidence =
"unverified"` on `agy-acp`, `grok-acp`, and `zcode-app`), keeping explicit
`true` fail-closed (`501 DRIVER_UNSUPPORTED`) on async-MCP drivers and
non-boolean values rejected with `400 BAD_REQUEST`. Remove
`snapshot_to_mcp_val` and `wait_response_to_mcp_val` from
`crates/dolgorae-mcp/src/tools.rs` so External Host and Scoped Actor MCP tools
return `SessionSnapshot.context_refs` with 1:1 HTTP/CLI parity (`ADR-006`
Decision 4, amending `ADR-003` D11/R3-17 while preserving
`check_mcp_aquarium_context_isolation` and D11 on Dolgorae-authored inputs and
direct provider requests, and disclosing that Scoped Actor MCP tool results may
be forwarded by provider CLIs to their model API). Restore observed Unicode
scalar lengths, array item counts, object property counts, exact finite numeric
values formatted from the original `serde_json::Number` (preserving precision
beyond `2^53`), and `oneOf` match counts in `crates/dolgorae-core/src/schema.rs`
validation errors without echoing raw string values. Update deploy-tier
`crates/dolgorae-cli/tests/activity_status_parity.rs` for the new omitted-field
smart default, synchronize `docs/protocol/openapi-v2.yaml`,
`docs/protocol/mcp-v2.md`, `docs/protocol/drivers-v2.md`,
`docs/protocol/provider-differences.md`, `skills/use-dolgorae/SKILL.md`,
`docs/specs/README.md` (removing pre-delivery implementing-task placeholders if
needed), and `CHANGELOG.md` (`v0.2.1 - Unreleased`), and pass full `make test`
(plus `make test-deploy` when authorized at Epic closeout).

Verification: core, API, MCP, and daemon parity tests verify omitted and `null`
`require_mcp_attach_verification` succeed with `evidence == "unverified"` on
async-MCP drivers and verify synchronously on `codex-app`/`claude-wire`,
explicit `true` fails closed with `501 DRIVER_UNSUPPORTED` on async-MCP
drivers, and non-boolean inputs fail with `400 BAD_REQUEST`; CLI tests verify
`None` serialization and `SessionSnapshot` parity; all 8 MCP snapshot and wait
call sites return full `context_refs` matching HTTP and CLI; schema validation
failure tests assert observed counts/lengths/exact large integers (e.g.
`9007199254740993`) with zero raw canary-string leakage; OpenAPI AST/router
tests and `python3 tools/check_v2_guards.py` pass; full `make test` passes (and
authorized closeout `make test-deploy` passes or records explicit host-login
status).

Epic acceptance: `TASK-163`, `TASK-164`, and `TASK-165` are `COMPLETED`;
`docs/specs/README.md`, `docs/architecture/README.md`, `ADR-006`,
`docs/protocol/{openapi-v2.yaml,mcp-v2.md,drivers-v2.md,provider-differences.md}`,
`skills/use-dolgorae/SKILL.md`, and `CHANGELOG.md` agree with the
implementation; the five deprecated `DriverCapabilities` booleans (`EPIC-033`),
`expected_session_revision` (separately gated on released Gul stopping
transmission), the fixed `~/.dolgorae` default home, and SQLite
`SCHEMA_VERSION = 8` remain intact; `python3 tools/check_v2_guards.py` passes
all line budgets and banned-term checks without the `CLAUDE_API_KEY` runtime
exemption; full `make test` passes inside isolated temporary homes without
mutating `~/.dolgorae` or `~/.local/bin/dolgorae`; and the single-consumer
dossier `docs/todo/TODO-PHASE1-P0-OPERATIONAL-REMEDIES.md` is retired during
`EPIC-042` closeout.

Canonical Outcomes:

- **Per-driver environment scrubbing (`TASK-163`)**: deleted
  `DENIED_API_KEY_ENV_VARS`, `is_denied_api_key_env`, and
  `ChildEnvPolicy::apply_to_std` from `dolgorae-driver-runtime` (`1,971 / 2,000`
  production lines), retired `DRIVER_RUNTIME_EXEMPT_PATTERN` in
  `tools/check_v2_guards.py`, moved provider auth/endpoint override denylists
  into all five Tier-1 drivers (preserving foreign keys and runtime variables),
  and parameterized conformance Scenario 02 and CLI E2E checks.
- **ZCode diagnostics, caching, Keychain guard, and `0.18.x` compatibility
  (`TASK-164`, `F1` fix `31eaa48`)**: bounded newline-framed redacted
  app-server `stderr` capture (`<= 8 KiB` tail, `> 64 KiB` lines discarded
  whole) with fixed-text `decrypt.rs` errors preserved, rolling zeroizing
  `PlanKey` history (cap `8`, fail-closed `Auth` past `8`), content-hashed
  `BundleFingerprint` `codesign` cache, fail-closed `DOLGORAE_ZCODE_BIN` +
  `enc:v2:os:` Keychain guard, strict 3-part SemVer `>= 0.18.4, < 0.19.0`
  `ToolList::Deny` with secondary isolated empty-MCP `toolCount` check,
  constrained-only `/rewind` and `/fork` refusal, and active/dropped `PlanKey`
  scrubbing on provider-supplied `TextDelta`/`ToolActivity` `item_id` values
  (`driver-zcode-app`: `4,849 / 5,000` production lines).
- **Smart async-MCP defaults, MCP `context_refs` parity, and schema bounds
  diagnostics (`TASK-165`)**: `CreateSessionRequest.require_mcp_attach_verification`
  is `Option<bool>` (omitted/`null` resolves to driver capability while explicit
  `true` fails `501` on async-MCP drivers and non-booleans fail `400`), all 8
  External Host and Scoped Actor MCP snapshot/wait call sites return full
  `SessionSnapshot.context_refs` (`dolgorae_turn_result` intentionally omits
  `context_refs`; `D13` ambient isolation intact; narrowed `D11` discloses
  Scoped Actor CLI forwarding), and `dolgorae-core/src/schema.rs` reports
  non-secret observed lengths, counts, exact `serde_json::Number` values, and
  `oneOf` match counts.

Result: accepted by Master after confirming full `make test` and
`make test-deploy` pass across commits `49e6dd1` (`TASK-163`), `cb5c877`
(`TASK-164`), `e6eceae` (`TASK-165`), `31eaa48` (`F1` redaction fix,
`Aquarium-Task: none`), and `cc854a0` (`deploy_live_agy_04` session isolation,
`Aquarium-Task: none`). Verified `gaori run full` (`make test`, exit `0`,
`80,191 ms`), `python3 tools/check_v2_guards.py` (`CORE GROUP 20,923 / 22,000`,
`dolgorae-driver-runtime 1,971 / 2,000`, `driver-agy-acp 2,205 / 5,000`,
`driver-claude-wire 2,201 / 5,000`, `driver-codex-app 2,019 / 5,000`,
`driver-grok-acp 2,217 / 5,000`, `driver-zcode-app 4,849 / 5,000`), non-live
deploy-tier (`17/17`: `3` unit + `11` int + `3` e2e) plus post-`F1` ZCode
conformance (`1/1`), live E2E (`29/29` across all 5 providers:
`activity_status_parity` `1/1`, `agy` `5/5` + fixed `04` `1/1`, `claude` `6/6`,
`codex` `6/6`, `grok` `5/5`, `zcode` `5/5`, plus Master-confirmed full
`make test-deploy`), Whole-Epic `herdr-review(codex, gpt-6.3-astra, high)` `r2
APPROVE` (`6/6 met`), `EE.EPIC-042.continuous` `PASS`, and clean `/tmp/dgt-*`.
Single-consumer work dossier retired during closeout; `CHANGELOG.md` entries
recorded under `v0.2.1 - Unreleased`.
