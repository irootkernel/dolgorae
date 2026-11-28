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

1. `EPIC-025` and `EPIC-026` are `COMPLETED`.
2. `EPIC-027`, `EPIC-028`, `EPIC-034`, `EPIC-029`, and `EPIC-030` run in that order. Together they turn the three shipped drivers into one verified provider-neutral interface. Each new part of the contract is built on Codex first, then Agy, then Claude.
3. `EPIC-035` follows `EPIC-034`. It changes only core, the API, the MCP server, and the CLI, so it may run alongside `EPIC-029` and `EPIC-030`.
4. `EPIC-031` follows `EPIC-030`.
5. In `EPIC-032`, `TASK-122` follows `EPIC-030` and `EPIC-035` and does not wait for `EPIC-031`. `TASK-132` follows `EPIC-031`.
6. `EPIC-033` follows `EPIC-030` and the Gul release that reads the capability fields added by `TASK-110`.
7. `EPIC-036` is independent of the driver sequence. It runs alongside `EPIC-027`, which produces only documents, and completes before `EPIC-028` starts, so that the shared runtime port inherits a tested behavior. `EPIC-028` and `TASK-108` carry that dependency. Its store change therefore lands before `TASK-118` splits the store.
8. `EPIC-037` is optional. It follows `EPIC-036` and depends on no other Epic. Master decides whether and when it runs. Its store changes land either before `TASK-118` starts or after it completes.

Sections below appear in delivery order, not in ID order. `EPIC-037` comes last
because it has no fixed slot.

Every session constraint that `EPIC-034` and `EPIC-035` add is opt-in. A session
that requests none of them behaves as it does today, so Gul needs no change.

There is one deliberate exception. Dolgorae supports subscription login only.
A driver removes API key variables from the provider's environment for every
session once it runs on the shared runtime: Codex from `TASK-109`, Agy from
`TASK-112`, and Claude from `TASK-115`. A session whose provider reports
usage-billed authentication fails at creation once the driver reports the
authentication mode: Codex from `TASK-124`, Agy from `TASK-133`, and Claude
from `TASK-134`.

`EPIC-036` changes one more thing for a session that requests nothing. From
`TASK-139`, every provider process receives the `AQUARIUM_CONTEXT` variable.
Everything else in `EPIC-036` and `EPIC-037` is additive, so Gul needs no
change.

## EPIC-025: Dolgorae v2 Actor Core (Stage 1)

Status: `COMPLETED`

| Task ID | Scope | Status |
| --- | --- | --- |
| `TASK-099` | Clean-break reset, 8-crate Rust 2024 workspace, complete driver-only `dolgorae-spi`, canonical v2 docs & OpenAPI/MCP/driver contracts, hardened offline static guards & `Makefile` | `COMPLETED` |
| `TASK-100` | Tier-1 structured drivers (`driver-codex-app`, `driver-claude-wire`, `driver-agy-acp`), scoped MCP injection, PGID teardown, and shared fake-stdio conformance suite | `COMPLETED` |
| `TASK-101` | `dolgorae-core`: Role/Persona loader, SQLite WAL event log & mailbox, decimal u64 cursor/revision ledger, optimistic concurrency checks, 256 KiB / 64 MiB content-addressed artifact store, delegation depth/cycle enforcement, writer lease, and actor token issuance | `COMPLETED` |
| `TASK-102` | `dolgorae-api` (UDS HTTP/1.1 JSON + SSE, `LOCAL_PEERCRED`, `Last-Event-ID` replay, `refresh_required`, heartbeat), `dolgorae-mcp` (External Host + Scoped Actor Mode), and `dolgorae-cli` (`serve`, `mcp`, `drivers`, session/role commands) | `COMPLETED` |
| `TASK-103` | Cold end-to-end verification of Stage 1 across all 8 crates, static guards, mock-driver E2E tests, and bounded opt-in live CLI smoke verification | `COMPLETED` |

## EPIC-026: Gul v2 Consumer Migration (Stage 2)

Status: `COMPLETED`

| Task ID | Scope | Status |
| --- | --- | --- |
| `TASK-104` | Migrate Gul consumer from `legacy/v0.1.4` gRPC to Dolgorae v2 UDS HTTP/1.1 JSON + SSE (`Cursor`/`Revision`, `highest_cursor`, `refresh_required`, `409` optimistic concurrency, generic interaction cards) | `COMPLETED` |

> Note: Gul H4 stays pinned to `legacy/v0.1.4` until `TASK-104` is completed and qualified.

## EPIC-027: Provider Characterization and Unified Driver Contract

Status: `PLANNED`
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

Status: `PLANNED`
Depends on: none.

Run the installed `codex`, `claude`, and `agy` CLIs through their structured
protocols from an isolated temporary Dolgorae home and workspace, and record
what each one does:

- whether every documented launch argument is accepted;
- session start and resume;
- the frames of one complete turn;
- every approval, permission, and question request kind, with the decisions it accepts;
- whether an interrupt is acknowledged and whether it addresses a turn or the whole session;
- structured output;
- where model and effort settings take effect (launch, session, or turn);
- MCP server injection;
- process crash and EOF;
- how expired authentication, exhausted quota, and rate limiting are reported;
- whether an inherited `HC_TERMINAL_ID` makes the CLI write terminal status sequences into the protocol stream;
- how to keep the user's own provider configuration (hooks, plugins, connectors, MCP servers, instruction and memory text, skills) out of a session while keeping the subscription login;
- how to remove or contain each native tool: shell, web, sub-agents, and file tools;
- how the authentication mode is reported, whether it is known before session creation returns, and whether an API key in the environment overrides the login;
- the read scope and write scope of each access mode, including temporary directories;
- how a caller-supplied MCP server attaches, where it runs relative to the provider sandbox, and how its tool calls are approved;
- how a turn ends after a request is denied;
- whether the web tool only searches or also fetches arbitrary addresses, and whether the query and the addresses can be recorded;
- whether extra directories can be attached read-only, and what read scope results;
- whether the provider can run without keeping its own conversation history.

Add a per-provider verified matrix to `docs/protocol/drivers-v2.md`. Each row
carries the CLI version and is marked observed or unobserved. List every place
where a Python fake under `crates/drivers/*/tests/` differs from the
observation. Record a failure state as unobserved when provoking it would
disturb the account. Each live run requires Master's authorization for that run.

Two authorized live rounds on 2026-11-28 already produced the observations
below. They drove each CLI directly, not through the Dolgorae drivers. Record
them in the matrix, and re-observe a row only when the installed version
differs. When this Task completes, the list lives in
`docs/protocol/drivers-v2.md` and is removed from this entry.

- Codex CLI 0.172.0:
  - A per-thread `config` in `thread/start` removes hooks, memory, plugin and connector tools, and the user's MCP servers (each by name with `enabled: false`). Launch-level `-c` overrides did not remove the servers.
  - `agents.enabled = false` removes the sub-agent tools, `web_search = "disabled"` removes the web tool, and turning off the shell features removes the shell.
  - `sandbox_workspace_write` can exclude both temporary directories and turn network access off. The `thread/start` response reports the sandbox, the approval policy, and the instruction files it loaded.
  - The user's global instruction file and a skill list still enter the session. No setting that removes them was found.
  - Without the shell there is no native tool that reads a file. The patch tool creates, modifies, and deletes workspace files without approval and asks before touching a path outside the workspace.
  - Account and rate-limit notifications report the authentication mode, the plan, the usage percentage, and the reset time.
  - A sub-agent inherits a read-only sandbox.
- Claude Code 2.1.332:
  - `--setting-sources ""` with `--strict-mcp-config --mcp-config <path>` keeps the login and loads no user hooks, instruction files, plugins, or skills. `--safe-mode` drops the caller's MCP server, and `--bare` never reads the login, so neither is usable.
  - `--tools` limits the native tools to an exact list. `--restricted` confines the file tools to the working directory and refuses outside paths outright, but leaves web search and the sub-agent tool unless `--tools` removes them.
  - `--allowedTools` lets a named MCP tool run with no permission request.
  - The session start event reports the API key source, and `claude auth status --json` reports the login method and subscription type.
  - There is no native tool that deletes a file.
- Agy 1.5.19:
  - `agy acp --gemini-dir <separate directory>` keeps the login and loads no user rules, skills, or plugins.
  - The `session/new` response reports the subscription tier.
  - In an isolated session a read outside the workspace asks for permission. In `accept-edits` mode, creating and modifying workspace files asks for nothing, while deletion, outside writes, and network commands ask.
  - A rejected permission ends the turn with `end_turn` and no assistant message. The session stays usable.
  - `search_web` runs without permission, and no way to remove it was found.
- All three:
  - A caller-supplied MCP server runs outside the provider sandbox.
  - Each provider asks for approval per MCP tool call, so `auto_deny` and `auto_approve_scoped` deny every MCP tool call today.

Still unobserved: what the Codex `functions.exec` tool, which remains after the
shell is removed, can reach; whether a Codex sub-agent inherits denied
approvals; Codex isolation through a separate home directory; whether Agy's
sub-agent tools ask for permission; Agy `--sandbox`; what Agy reports under
API key authentication; and the web tool questions above.

Verification: every matrix row cites an observation or is marked unobserved; no
credential, token, or raw provider transcript is committed; `make format-check`
passes.

### TASK-106: Record ADR-002 for the Driver Runtime, Contract, and Activity Status

Status: `PLANNED`
Depends on: `TASK-105`.

Record `ADR-002` in `docs/architecture-decision-records/README.md`. Master
accepted these directions during planning on 2026-11-28; the ADR states each
with its rationale and refines it against the `TASK-105` matrix:

- Provider differences fall into three classes: absorbed inside the driver, surfaced as a capability that core or a client branches on, or kept visibly distinct because unifying them would overstate a guarantee (for example, how strongly `read_only` is enforced).
- A ninth workspace crate holds provider-neutral driver runtime mechanics: line framing, request correlation, process-group supervision, and binary probing. Policy and translation stay in each driver.
- The drivers share one internal layout: `lib`, `launch`, `protocol`, `translate`, and `session`.
- The repository pattern applies only to `dolgorae-core` persistence, as per-aggregate modules without traits.
- A public contract change is additive first. A superseded field is marked deprecated and removed only after Gul reads its replacement.
- Each session exposes an activity status in the herdr-core OSC 7501 vocabulary: states `idle`, `working`, `done`, `blocked`, and `error`, and blocked kinds `auth`, `quota`, `rate_limit`, `permission`, and `question`. The status is delivered through the API and MCP, stays separate from the lifecycle `status`, and adds no terminal or PTY path.

Master also accepted these directions on 2026-11-29, after the requirements
exchange with Haeryong:

- A caller requests constraints at session creation, and each carries `required`. A required constraint that cannot be enforced fails creation. An optional one lets creation proceed and is reported as unverified.
- A session reports what was actually applied. Each value carries one of three evidence levels: `provider_reported`, `dolgorae_enforced`, or `unverified`.
- The tool surface is judged by effect. Native tools outside the requested surface are either removed, or contained so that they cannot write outside the write scope, run commands, or use the network. The session reports which form applies, what enforces it, and which native tools remain.
- Provider configuration isolation is a per-session option reported in two groups. User hooks, plugin and connector tools, and user-level MCP servers must be removed. Instruction text, memory text, and skill lists are removed where the provider allows it and reported where it does not.
- Web search is a separate per-session option that a restricted tool surface leaves off unless requested. A provider that cannot remove it reports it as present.
- An `allow` rule lets tool calls to an MCP server run under any approval policy without an interaction. It applies only to servers the caller declared at session creation and to Dolgorae's own mailbox tools.
- Dolgorae supports subscription login only. Drivers remove API key variables from the provider's environment for every session, because a key there can override the login, and a session whose provider reports usage-billed authentication fails at creation. This changes behavior for sessions that request no constraint, and the ADR records it as deliberate.
- Each driver carries a plain list of qualified provider versions. There are no version ranges or compatibility profiles.
- A consumer may run its own daemon with a dedicated home and socket. The CLI already accepts both. `ADR-002` amends decision 5 of `ADR-001`. `TASK-107` updates the documents that state the old rule.
- Core decides that a turn ended because a request was denied. It derives this from the turn's denied interactions and the absence of a final answer. A driver reports such a turn as completed, not as failed.
- The activity status vocabulary is adopted as Dolgorae's own. Core, API, and MCP source never name `herdr-core`, which the guard forbids there.

Decide the remaining details: how long `done` persists; the status of a parent
session while a delegated child works or waits for approval; the shared crate's
name and how the guard's `driver-*` rules treat it; where the shared conformance
suite and a shared mock driver live; how a removal deadline is expressed;
whether drivers scrub more of the child process environment than API key
variables; the wire shape of constraints and evidence levels; and the line
budgets. The budgets are 1,500 lines per driver and 15,000 for the core group,
which held 11,633 at planning time. Size them for the scope of `EPIC-034` and
`EPIC-035`. State the amendment to decision 1 of `ADR-001` that the ninth crate
and any new budget require.

`ADR-002` also states the environment rule from `EPIC-036`, which `TASK-137`
records in `ADR-003`: Dolgorae sets or removes `AQUARIUM_CONTEXT` each time it
starts a provider process. The shared runtime owns that rule once a driver is
ported.

Record these rejected alternatives: runtime helpers inside `dolgorae-spi`;
per-driver deduplication only; repository traits over the single SQLite store;
replacing fields in one release coordinated with Gul; and collapsing the three
drivers into a single ACP driver.

Verification: `ADR-002` does not contradict `ADR-001`, and every departure from
it is stated as an amendment; `make format-check` passes.

### TASK-107: Specify the Driver Contract and Activity Status

Status: `PLANNED`
Depends on: `TASK-106`.

Update `docs/specs/README.md`, the owner of externally observable behavior, with:

- the capability model that replaces the flat boolean flags;
- driver error classification;
- the invariants every driver must hold, including that a turn interrupt ends in `turn_completed` with `interrupted`, that a process exit closes an open turn before the session, and that a failed turn submission leaves no `turn_started` behind;
- the activity status state machine and its mapping from interactions and errors;
- the additive, deprecate, then remove procedure for public fields;
- session constraints, each with `required`, and the effective settings report, each value with its evidence level or `null` when it cannot be observed: working directory, write scope, read scope, network access, model, effort, authentication mode, tool surface, configuration isolation by group, attached MCP servers with tool counts, mailbox output availability, approval behavior with a session-wide count of denied interactions, and driver binary identity (path, SHA-256, version, and whether the version is on the driver's published qualified list);
- that "workspace only" excludes temporary directories, and that web search is an option a restricted tool surface leaves off;
- authentication mode values `subscription`, `usage_billed`, `login_required`, and `unknown`, with subscription as the only supported mode;
- read roots: extra directories attached read-only at session creation, and the effective read scope;
- workspace editing: a workspace-writing session creates and modifies files inside the workspace without a caller round trip, touches nothing outside it, runs with the shell off, and returns a structured final output. Deletion is not required;
- that a consumer may run a daemon with a dedicated home and socket. Update section 4 of this specification, section 4 of `docs/architecture/README.md`, and the rule in `AGENTS.md` that fixes the per-user home, so that all three say the default home is fixed and an explicit home and socket select a separate instance;
- exit proof: the leader's exit and an empty process group reported separately, and `unknown` for escaped descendants and for sessions recovered after a daemon restart;
- turn records in single and list form, with a count of denied interactions and a distinct status or error code for a turn that ends because a request was denied;
- session purge;
- non-persistent provider history as an optional constraint;
- inline instructions passed at session creation with a name, and their SHA-256;
- mailbox messages with a `kind`, sender attribution that separates host-posted messages from the session's own, guaranteed delivery with the first turn, a record of the message IDs delivered with each turn, an opt-in mailbox tool profile, and limits on count and size;
- caller-supplied MCP servers, creation failure when a declared server does not attach, the `allow` rule with a report of who enforces it, and the rule that `env` values never appear in argv, events, logs, or snapshots;
- the tool activity record: server, tool name, outcome, and time for every call, the paths read and written for native file tools, the query and addresses for web search where the provider exposes them, what was requested for a denied request, and whether each provider's web tool only searches or also fetches arbitrary addresses;
- driver error codes that keep the provider's `native_code`, with a generic code for signals not yet observed;
- a feature list per driver, including whether the provider can delete workspace files.

Name the implementing Task for each requirement that is not yet implemented.
Recheck and reconcile the documentation inconsistencies found during planning:
the `agy` launch arguments in `ADR-001` against the other documents; the Gul
migration wording in this roadmap, `docs/README.md`, the root `README.md`, and
`ADR-001`; the CLI command name `driver` against `drivers`; provider status
wording in `skills/use-dolgorae/SKILL.md` that does not reflect how far each
driver has been verified; `DF-V2-006`, which still names the completed
`TASK-104` as the place to verify it; and the `TASK-100` scope text, which
names a shared conformance suite that was delivered as three separate
per-driver test files.

Verification: the specification agrees with `ADR-002`; each listed
inconsistency is resolved or recorded with its owner; `make format-check` passes.

Epic acceptance: the verified matrix, `ADR-002`, and the specification agree
with one another; the draft contract has been sent to Haeryong and its review
is resolved; and Master accepts the result as the basis for `EPIC-028`.

## EPIC-036: Aquarium Correlation Context

Status: `PLANNED`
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
- Only the short-lived `dolgorae session start` command reads the variable from its own environment. `dolgorae serve` and `dolgorae mcp` never read it. Work started through an MCP server carries references only when the caller passes `context_refs` (D13).
- When explicit and ambient references meet, the explicit ones come first, the ambient ones follow, and duplicates are removed (D10). A malformed explicit reference, or more than sixteen explicit references, fails the request.
- An ambient value that cannot be parsed, or whose `v` is not `1`, is ignored as a whole. Otherwise each invalid ambient reference is dropped on its own, and so is each one beyond the bound. In every such case the command proceeds and reports one diagnostic (D25).
- References are attribution hints and grant nothing. Dolgorae checks the grammar and the bounds and does not resolve a reference. A reference never enters a digest, an idempotency key, or a prompt (D11).
- Dolgorae computes no Git reference (D12). It accepts `aq:git:*` references from a caller like any other, and the workspace filter stays a path filter on Dolgorae's own API.
- A session ID is an identifier and not a credential.
- Gul registers one Dolgorae instance (D14). A reference does not name the daemon instance, so a reference to a session of another instance stays unresolved.

If a provider does not pass the variable on to the commands it runs, report it
to Master when it is found.

### TASK-137: Specify the Correlation Context and Record ADR-003

Status: `PLANNED`
Depends on: none.

Record `ADR-003` in `docs/architecture-decision-records/README.md` with the
rules above and their rationale. Record these rejected alternatives: an opaque
external label beside `context_refs`; a parent reference; exporting
`DOLGORAE_SESSION_ID` and `DOLGORAE_ROOT_SESSION_ID` to providers; an MCP
server that reads the variable from its launch environment; and a Dolgorae
surface that relays another tool's observations.

Update `docs/specs/README.md`, the owner of externally observable behavior,
with a correlation context section: the two reference kinds and their native
ID form, `context_refs` at session creation and in the snapshot, the bounds,
the merge rule, the exported variable and its composition, the set-or-remove
rule, which commands read the variable, and the two list filters. Add to
section 4 that a session ID is not a secret and what an agent without an OS
sandbox can already do with its own session. Update
`docs/architecture/README.md`: the provider environment in section 4 and a
non-goal row for aggregating other tools in section 5. Cite the shared
interface text by repository, path, version, and commit.

Decide the remaining details: whether a delegated child inherits the
references stored on its parent; whether an `Aquarium-Context` header on
session creation adds to the stored references or is only recorded for audit;
how the store holds the references so that the reference filter stays exact
and indexed; the filter's behavior for a workspace path that no longer
exists; and where the export reports the diagnostic for references it leaves
out. Name the implementing Task for each requirement, and the Task that
synchronizes each protocol document.

Review items for this Task. It also writes the rule for each item listed
under `TASK-138` and `TASK-139`.

- Review R1-28 and R3-18: the interface text names `Aquarium-Context` as an explicit carrier of references on a service call, so the header decision above must agree with it and cannot leave a caller's references unrecorded without saying so. If the header's references are stored, state their order and the duplicate rule when one request carries both the header and `context_refs`.
- Review R3-17: the External Host and Scoped Actor MCP tools return whole session snapshots to the model as tool results, so `context_refs` in the snapshot would reach the model. Open question for Master, open item 17 of the interface text: does a model-facing MCP tool result count as forwarding references to a model provider under D11, so that these tools leave the references out, or does D11 cover prompts only? `TASK-138` implements the answer.

Verification: `ADR-003` does not contradict `ADR-001`; the specification
agrees with `ADR-003` and with the cited interface text; `make format-check`
passes.

### TASK-138: Record Context References and Add the Session List Filters

Status: `PLANNED`
Depends on: `TASK-137`.

Accept `context_refs` at session creation through the API, the External Host
MCP `dolgorae_session_start` tool, and `dolgorae session start --context-ref`.
Validate the grammar and the bounds, store the references, and return them in
the session snapshot. Report the field in `GET /v2/capabilities`, so that a
caller can tell this daemon from an older one that ignores it. Make
`dolgorae session start` merge the references in its own `AQUARIUM_CONTEXT`
after the explicit ones. Add the `workspace` and `context_ref` filters to
`GET /v2/sessions` and to `dolgorae session list`, with the indexes they need.
The workspace filter matches the canonical path exactly. Synchronize
`docs/protocol/openapi-v2.yaml`, `docs/protocol/mcp-v2.md`, and
`skills/use-dolgorae/SKILL.md`.

Verification: core, API, MCP, and CLI tests cover a session with references, a
malformed reference, each bound, sixteen explicit references accepted and a
seventeenth refused, and both filters alone and combined with the existing
ones; CLI tests cover the merge with a valid ambient value, an
unparseable one, one whose `v` is not `1`, one invalid reference among valid
ones, and an overflow, each with its single diagnostic; a session created
without references reports an empty list, and so does a session stored before
this change; existing responses keep every current field; `make test` passes.

Review items for this Task:

- Review R1-26: sixteen references of 256 bytes exceed 4,096 bytes before any JSON syntax, and the interface text does not say what happens when valid references overflow the byte bound. Define how the bytes are measured, how whole references are kept in merge order, and how a parseable value whose `refs` has the wrong shape is treated. Add vectors at 4,095, 4,096, and 4,097 bytes. `TASK-139` applies the same rule to the export.

### TASK-139: Export the Context to Provider Processes

Status: `PLANNED`
Depends on: `TASK-138`.

Add a provider-neutral environment map to the session and resume
specifications in the SPI, with a default. Compose `AQUARIUM_CONTEXT` in core
from the session's own two references and at most fourteen of its stored
references that are not Dolgorae's, in stored order. Apply the map in
`driver-codex-app`, `driver-agy-acp`, and `driver-claude-wire` on start and on
resume, and remove an inherited value when the map carries none. Set the same value in the `env` of each MCP entry
that Dolgorae injects, so that what such a server's process holds does not
depend on what the provider passes on. `dolgorae serve` and `dolgorae mcp` do
not read the variable. Each driver has fewer than 80 lines of budget left, so
the change in a driver stays minimal. Synchronize
`docs/protocol/drivers-v2.md`.

Verification: core tests cover the composition, including a stored Dolgorae
reference that is not exported, a root session, records that store fourteen,
fifteen, and sixteen references of other tools, and a nested launch whose
record holds two Dolgorae references and fourteen others, all of which are
exported; tests against each driver's
fake confirm the value at start and at resume, that a value set in the
daemon's environment is replaced, and that neither the actor token nor a
`DOLGORAE_*` variable is added; a test confirms the value in an injected MCP
entry; the guard reports every crate within budget; `make test` passes.

Review items for this Task:

- Review R1-15: "provider" means two things here. The local provider process receives the variable (D13), while a request to the provider's model API and a prompt never carry a reference (D11). State both boundaries in the driver protocol document.
- Review R1-26: apply the byte rule from `TASK-138` to the exported value, and test it at 4,095, 4,096, and 4,097 bytes.
- Review R3-19, with R5-20 on the consuming side: each driver also starts a provider for a version probe, outside start and resume, and every spawn inherits the daemon's environment. Set or remove the variable at every provider spawn, including a probe that has no session, and remove an inherited `DOLGORAE_ACTOR_TOKEN`. Seed both variables in the daemon's environment and check the child's actual environment for probe, start, and resume, apart from the scoped MCP entry.

### TASK-140: Verify Context Propagation

Status: `PLANNED`
Depends on: `TASK-139`.

Add an end-to-end test in an isolated temporary home: `dolgorae session start`
with an ambient value and an explicit reference, the stored references, the
filters, and the variable a fake provider received. Then observe each provider
once against the live CLI: whether the variable reaches a command the provider
runs, and whether it reaches an MCP server the provider starts. Record each
result in `docs/protocol/drivers-v2.md` with the CLI version, marked observed
or unobserved. Each live run requires Master's authorization for that run.

Verification: the end-to-end test passes; every provider row cites an
observation or is marked unobserved; no credential, token, or raw provider
transcript is committed; `make test` passes.

Epic acceptance: a caller can attach references to a session and find
sessions by workspace or by reference; a command run by the provider sees the
session's own references and the caller's on each provider where the live
observation confirmed it; every provider that does not pass the variable on
has been reported to Master; and Gul needs no change to keep working.

## EPIC-028: Driver Foundation and Codex Reference Adapter

Status: `PLANNED`
Depends on: `EPIC-027` and `EPIC-036`.

Goal: Build the shared driver runtime and make `driver-codex-app` the reference
adapter. At planning time the three drivers held 1,467, 1,424, and 1,432
production lines against a 1,500-line budget and duplicated about twenty
runtime patterns, so no driver had room to close its gaps.

### TASK-108: Add the Shared Driver Crate and Amend the Guards

Status: `PLANNED`
Depends on: `EPIC-027` and `EPIC-036`.

Update `docs/architecture/README.md` sections 1 through 3 first. Then align
`tools/check_v2_guards.py` and its tests (expected crates, dependency rules, a
line budget for the shared crate, and the provider-vocabulary scan over it),
the workspace manifest, and the crate descriptions in `AGENTS.md`, the root
`README.md`, and `skills/use-dolgorae/SKILL.md`. Add the shared crate as an
empty skeleton.

Verification: the guard's own tests pass and `make test-prepare` passes.

### TASK-109: Extract the Shared Driver Runtime and Port Codex

Status: `PLANNED`
Depends on: `TASK-108`.

Move line framing, request correlation with timeouts, process-group
supervision with a dedicated reaper thread, and binary resolution with version
probing into the shared crate. Restructure `driver-codex-app` into the layout
from `ADR-002`. Observable behavior does not change, with one named exception
that `ADR-002` requires: the shared runtime removes API key variables from the
child environment. The exception is implemented and tested here, and the Agy
and Claude ports inherit it. The supervision also records the leader's exit
and whether the process group is empty, for `TASK-110` to report. This Task
builds the shared reaper that `DF-V2-001` asked for and absorbs the Codex part
of `DF-V2-003`.

The shared runtime also takes over the session environment that `TASK-139`
added to each driver: it sets `AQUARIUM_CONTEXT` from the session specification
and removes an inherited value. The Agy and Claude drivers keep their own
implementation until their ports.

Verification: the existing Codex integration tests pass without modification,
including the environment tests from `TASK-139`; a test confirms that an API
key variable set in the daemon's environment does not reach the child; the
guard reports every crate within budget; the opt-in Codex live smoke test
passes.

### TASK-110: Implement the Revised Driver Contract in the SPI and Core

Status: `PLANNED`
Depends on: `TASK-109`.

Implement the `TASK-107` contract. Add the new capability fields, including
the per-driver feature list with whether the provider can delete workspace
files, and keep the existing boolean fields, marked deprecated. Add error
classification, with the provider's `native_code` kept and a generic code for
unobserved signals, and session-level capabilities. Make `close` return the
exit proof that the shared runtime recorded. Make the engine act on the
contract: check resume support before resuming, and report a per-turn effort
that the driver cannot apply as not applied, without failing the turn and
without dropping it silently. Synchronize `docs/protocol/openapi-v2.yaml` and
`docs/protocol/drivers-v2.md`. Bring `driver-codex-app` into conformance,
including closing an open turn when the process exits.

`driver-agy-acp` and `driver-claude-wire` are not ported yet and have fewer
than 80 lines of budget left. Give every SPI addition in this Task and in
`EPIC-034` a default, so that the two drivers compile unchanged or with a
minimal change, keep their behavior, report what they cannot yet observe as
unknown or unverified, and stay within budget.

Verification: SPI tolerant-reader tests cover the new types; core engine tests
cover the new branches; existing API responses keep every current field;
`make test` passes.

### TASK-111: Build the Shared Driver Conformance Suite

Status: `PLANNED`
Depends on: `TASK-110`.

Express the contract invariants as scenarios that run unchanged against each
driver's fake. Pass them with Codex.

Verification: the suite passes against the Codex fake, and a deliberately
violated invariant makes it fail.

Epic acceptance: `driver-codex-app` runs on the shared runtime within budget,
conforms to the revised contract, passes the shared suite, and passes its live
smoke test.

## EPIC-034: Session Constraints and Effective Settings

Status: `PLANNED`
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

Status: `PLANNED`
Depends on: `EPIC-028`.

Split `crates/dolgorae-core/src/store.rs` into per-aggregate modules without
introducing traits. Include the remaining `DF-V2-004` hardening (resume failure
rollback and exact turn-placeholder clearing) and the shared transaction helper
from `DF-V2-005`. This Task comes first because the rest of this Epic and all
of `EPIC-035` add to the store, which held 3,029 lines in one file at planning
time.

Verification: the existing core tests pass without modification; new tests
cover the resume rollback and the placeholder clearing; the core group stays
within its line budget.

### TASK-124: Add Session Constraints and the Effective Settings Report

Status: `PLANNED`
Depends on: `TASK-118`.

Implement the constraint and evidence model from `TASK-107` in the SPI, core,
and API. Accept constraints at session creation, each with `required`. Fail
creation when a required one cannot be enforced, and report an optional one
that cannot be enforced as unverified. Report the effective settings in the
session snapshot, each value with its evidence level or `null`: working
directory, write scope, read scope, network access, model, effort,
authentication mode, approval behavior with a session-wide count of denied
interactions, non-persistent provider history, and driver binary identity
(path, SHA-256, version, and qualified flag). Compute the path and SHA-256 in
the shared driver crate, so that the Agy and Claude ports inherit them. Add
the qualified version list to each driver's capabilities, empty until a live
verification Task enters a version. Determine the authentication mode before
session creation returns, and fail creation when the provider reports
usage-billed authentication.

In `driver-codex-app`, read the sandbox, network, and approval values that
`thread/start` returns, request the temporary directory exclusions, report the
authentication mode from the account report by the mechanism `TASK-105`
confirmed to be available before creation returns, and request a
non-persistent thread when asked. Synchronize `docs/protocol/openapi-v2.yaml`
and `docs/protocol/drivers-v2.md`.

Verification: SPI, engine, and API tests cover the new types, the creation
failure for a required constraint, the unverified report for an optional one,
the usage-billed failure, and the binary identity; a session that requests no
constraint sends the same `thread/start` parameters as before; existing API
responses keep every current field; `make test` passes.

### TASK-125: Add Tool Surface Control and Configuration Isolation

Status: `PLANNED`
Depends on: `TASK-124`.

Add the tool surface request (the native tool group and the allowed MCP
servers), the configuration isolation option, and the web search option, each
with its report in the effective settings. Report isolation per group with an
evidence level. In `driver-codex-app`, apply the per-thread isolation settings,
remove the shell, web, and sub-agent tools as requested, and report the form
(removed or contained), the enforcer, the remaining native tools, and the
instruction files the provider loaded. Codex isolation stays partial: the
user's global instruction file and skill list remain and are reported.
Synchronize `docs/protocol/openapi-v2.yaml` and `docs/protocol/drivers-v2.md`.

Verification: core and API tests cover each request and its report; tests
against the Codex fake cover each option; a session that requests none of them
sends the same parameters as before; `make test` passes.

### TASK-126: Accept Caller-Supplied MCP Servers and the Allow Rule

Status: `PLANNED`
Depends on: `TASK-124`.

Accept `mcp_servers` in the session creation request and pass them through the
existing `McpServerInjection`. Keep `env` values out of argv, events, logs, and
snapshots. Add the `allow` rule to interaction evaluation for servers the
caller declared and for Dolgorae's own mailbox tools, and report whether the
provider or Dolgorae enforces it. Report the attached servers and their tool
counts, and fail creation when a declared server does not attach. In
`driver-codex-app`, answer an allowed tool call request without an
interaction. Synchronize `docs/protocol/openapi-v2.yaml`,
`docs/protocol/mcp-v2.md`, and `docs/protocol/drivers-v2.md`.

Verification: policy tests cover an allowed server, an undeclared server, and
each approval policy; tests cover the creation failure for a server that does
not attach and the reported tool counts; a test confirms that no `env` value
reaches argv, an event, a log line, or a snapshot; `make test` passes.

### TASK-135: Attach Read-Only Roots

Status: `PLANNED`
Depends on: `TASK-124`.

Accept `read_roots` at session creation: extra directories that the session
may read and may not write. Report the effective read scope. In
`driver-codex-app`, attach them by the mechanism that `TASK-105` observed.
Where a provider cannot attach a directory read-only, the constraint follows
the `required` rule. Synchronize `docs/protocol/openapi-v2.yaml` and
`docs/protocol/drivers-v2.md`.

Verification: core and API tests cover the request, the report, and a
directory that does not exist; a test against the Codex fake covers the
attached roots; `make test` passes.

### TASK-136: Extend the Tool Activity Record

Status: `PLANNED`
Depends on: `TASK-126`.

Extend the tool activity event in the SPI and core to the record that
`TASK-107` specifies: the MCP server, the tool name, the outcome, and the time
for every call; the paths read and the paths written, kept apart, for native
file tools; the query and the addresses for web search where the provider
exposes them; and what was requested for a denied request. The existing fields
stay. In `driver-codex-app`, fill the record, including the web search item
that the driver ignores today. Synchronize `docs/protocol/openapi-v2.yaml` and
`docs/protocol/drivers-v2.md`.

Verification: SPI tolerant-reader tests cover the new fields; core tests cover
the durable event for a read, a write, a web search, an MCP call, and a denied
request; existing events keep every current field; `make test` passes.

### TASK-127: Extend Conformance to Constraints and Verify Codex Live

Status: `PLANNED`
Depends on: `TASK-125`, `TASK-135`, and `TASK-136`.

Add constraint scenarios to the shared conformance suite. Run `driver-codex-app`
against the live CLI and compare each value in the effective settings report
with what the provider did: writes outside the workspace and in temporary
directories, reads outside the workspace and inside a read root, network
access, the tool list, the loaded configuration, an allowed MCP tool call, the
tool activity record, and the authentication mode. Run one workspace-editing
session that creates and modifies files without a caller round trip, with the
shell off, and returns a structured final output. Resolve the Codex rows that
`TASK-105` left unobserved, or state them as residual risk. Enter the verified
Codex CLI version in the driver's qualified version list.

Verification: the suite passes against the Codex fake; an authorized opt-in
live run confirms the report; `make test` passes.

Epic acceptance: a caller can request constraints, isolation, a tool surface,
read roots, and its own MCP servers on `codex-app`; the effective settings
report matches what an authorized live run observed; and every constraint the
driver cannot meet has been reported to Master.

## EPIC-029: Agy Adapter Verification and Gap Closure

Status: `PLANNED`
Depends on: `EPIC-034`.

Goal: Bring `driver-agy-acp` onto the shared runtime, close its contract gaps,
and verify it against the real CLI.

### TASK-112: Port the Agy Driver to the Shared Runtime

Status: `PLANNED`
Depends on: `EPIC-034`.

Restructure `driver-agy-acp` onto the shared crate and the `ADR-002` layout.
Observable behavior does not change, except for what the shared runtime brings
with it: the removal of API key variables, the exit proof, and the binary
identity. `Drop` teardown moves from a runtime-spawned task to the shared
reaper thread, as `DF-V2-001` asked. This Task absorbs the Agy part of
`DF-V2-003`.

Verification: the existing ACP conformance tests pass without modification; the
guard reports the crate within budget.

### TASK-113: Conform the Agy Driver to the Base Contract

Status: `PLANNED`
Depends on: `TASK-112`.

Align the Agy fake with the `TASK-105` observations first, so that the suite
runs against observed behavior. Report resume support per session from what
the agent advertises, in place of the fixed probe value. Meet the interrupt
invariant with session-level cancel. Handle effort that persists across turns
once set. Classify errors. Emit `turn_started` only after the submission
reaches the process. Fix the defect that left the final answer out of the
durable timeline in three of four live turns. Report a turn that the provider
ends without output after a denied request as completed, not as failed.

Verification: the base scenarios of the shared conformance suite pass against
the aligned Agy fake; a test covers a final answer that arrives without
streamed chunks.

### TASK-133: Meet the Session Constraint Contract on Agy

Status: `PLANNED`
Depends on: `TASK-113`.

Meet the `EPIC-034` contract in `driver-agy-acp`. Isolate configuration with a
separate configuration directory, which also removes the user-level permission
settings that `DF-V2-002` describes. Map what the provider reports to the four
authentication mode values as `TASK-105` observed them, determine the mode
before session creation returns, and fail creation on usage-billed
authentication. Use `unknown` only where the provider gives no way to tell the
modes apart, and report that to Master. Keep the provider's default mode for a
workspace-writing session: under `auto_approve_scoped` the driver already
approves edits inside the workspace itself, with its path check, so there is
no caller round trip and no mode change. Report the tool surface as contained
by approvals, and web search as present, because Agy cannot remove it. Answer an allowed MCP tool
call without an interaction. Attach read roots, fill the tool activity record,
and report non-persistent history, each by the mechanism `TASK-105` observed or
as unverified where there is none.

Verification: the constraint scenarios of the shared conformance suite pass
against the Agy fake; a session that requests no constraint sends the same
launch arguments, session parameters, and mode as before.

### TASK-114: Verify the Agy Driver Against the Live CLI

Status: `PLANNED`
Depends on: `TASK-133`.

Extend the opt-in live test from `probe()` to a turn, an approval, an
interrupt, and a resume. Report how `read_only` is enforced. Resolve
`DF-V2-002`: confirm that configuration isolation closes the path by which
user-level permission settings pre-allow edits, evaluate `--sandbox`, and state
the residual risk for a session that does not request isolation. Compare the
effective settings report with what the provider did and run the
workspace-editing session, as `TASK-127` does for Codex. The structured final
output matters most here, because Agy has no native output schema. Check
whether the sub-agent tools ask for permission. Correct the fake wherever the
live run shows a difference that `TASK-113` and `TASK-133` did not cover.
Enter the verified Agy CLI version in the driver's qualified version list.

Verification: an authorized opt-in live run passes; `make test` passes.

Epic acceptance: `driver-agy-acp` passes the shared suite and an authorized
live run; its `read_only` enforcement level is reported truthfully; its
effective settings report matches what the live run observed; and every
constraint it cannot meet has been reported to Master.

## EPIC-030: Claude Adapter Verification and Gap Closure

Status: `PLANNED`
Depends on: `EPIC-029`.

Goal: Bring `driver-claude-wire` onto the shared runtime, close its contract
gaps, and verify it against the real CLI.

### TASK-115: Port the Claude Driver to the Shared Runtime

Status: `PLANNED`
Depends on: `EPIC-029`.

Restructure `driver-claude-wire` onto the shared crate and the `ADR-002`
layout. Observable behavior does not change, except for what the shared
runtime brings with it: the removal of API key variables, the exit proof, and
the binary identity. `Drop` teardown moves from a runtime-spawned task to the shared reaper thread,
as `DF-V2-001` asked. This Task absorbs the Claude part of `DF-V2-003`.

Verification: the existing fake-stdio tests pass without modification; the
guard reports the crate within budget.

### TASK-116: Conform the Claude Driver to the Base Contract

Status: `PLANNED`
Depends on: `TASK-115`.

Make the Claude fake reject unexpected arguments and align it with the
`TASK-105` observations first, so that the suite runs against observed
behavior. Extend the interaction kinds and decision options to what `TASK-105`
observed. Apply a per-turn effort, or report it as not applied without failing
the turn. Stop a second turn from overwriting the active one. Emit no
`turn_started` for a submission that fails to reach the process. Close an open
turn when the process exits. Classify errors.

Verification: the base scenarios of the shared conformance suite pass against
the aligned Claude fake.

### TASK-134: Meet the Session Constraint Contract on Claude

Status: `PLANNED`
Depends on: `TASK-116`.

Meet the `EPIC-034` contract in `driver-claude-wire`. Isolate configuration by
loading no user setting sources. Limit the native tools to an exact list and
confine file tools to the workspace with restricted mode. Let the provider
allow the tools of a declared MCP server and of Dolgorae's own mailbox server,
and report that enforcement as provider-enforced. Determine the authentication
mode before session creation returns, by the mechanism `TASK-105` confirmed,
because the session start event can arrive only after the first turn is
submitted. Check it again against that event, and fail creation on
usage-billed authentication. Attach read roots, fill the whole tool activity
record from `TASK-136`, including the paths a completed call touched, and
request non-persistent history, each by the mechanism `TASK-105` observed or
as unverified where there is none.

Verification: the constraint scenarios of the shared conformance suite pass
against the Claude fake; a session that requests no constraint sends the same
launch arguments as before.

### TASK-117: Verify the Claude Driver Against the Live CLI

Status: `PLANNED`
Depends on: `TASK-134`.

Confirm every launch argument against the live CLI. Extend the opt-in live test
from `probe()` to a turn, an approval, an interrupt, and a resume. Compare the
effective settings report with what the provider did and run the
workspace-editing session, as `TASK-127` does for Codex. Correct the fake
wherever the live run shows a difference that `TASK-116` and `TASK-134` did
not cover. Enter the verified Claude CLI version in the driver's qualified
version list.

Verification: an authorized opt-in live run passes; `make test` passes.

Epic acceptance: `driver-claude-wire` passes the shared suite and an authorized
live run with verified launch arguments; its effective settings report matches
what the live run observed; and every constraint it cannot meet has been
reported to Master.

## EPIC-035: Unattended Session Records

Status: `PLANNED`
Depends on: `EPIC-034`.

Goal: Give a consumer that runs sessions without a person watching what it
needs from core, the API, the MCP server, and the CLI: a record of each turn, removal of
a finished session, proof that the provider process is gone, instructions
supplied inline, and a mailbox that can carry notes into the first turn. No
Task here changes a driver crate, so this Epic may run alongside `EPIC-029` and
`EPIC-030`.

### TASK-128: Expose Turn Records

Status: `PLANNED`
Depends on: `EPIC-034`.

Expose turn records through the API, MCP, and CLI in single and list form. A
record carries the stored status, timestamps, and error, and adds the count of
interactions denied during the turn. Derive in core the status that `TASK-107`
specifies for a turn that ended because a request was denied. Synchronize
`docs/protocol/openapi-v2.yaml` and `docs/protocol/mcp-v2.md`.

Verification: core, API, MCP, and CLI tests cover both forms, the denied
count, and a turn that ends without output after a denial; existing responses
keep every current field.

### TASK-129: Add Session Purge and Report Exit Proof

Status: `PLANNED`
Depends on: `EPIC-034`.

Add a purge operation that removes a closed session's records, events, mailbox
messages, and unshared artifacts. Expose the exit proof that `close` returns:
the leader's exit and an empty process group as separate values, and `unknown`
for escaped descendants and for sessions recovered after a daemon restart.
Synchronize `docs/protocol/openapi-v2.yaml` and `docs/protocol/mcp-v2.md`.

Verification: a test confirms that nothing belonging to a purged session
remains and that a shared artifact survives; tests cover each exit proof
value, including a recovered session.

### TASK-130: Accept Inline Instructions

Status: `PLANNED`
Depends on: `EPIC-034`.

Accept an instruction text with a name at session creation, in place of a role
file lookup. Return its SHA-256 in the session snapshot. Role files keep
working as they do today. Synchronize `docs/protocol/openapi-v2.yaml` and
`docs/protocol/mcp-v2.md`.

Verification: core, API, and MCP tests cover an inline session, the returned
hash, and a request that names both a role and inline instructions.

### TASK-131: Reinforce the Mailbox for Notes

Status: `PLANNED`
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

Verification: core, API, and MCP tests cover first-turn delivery, the framing
by kind, the sender attribution, the delivery record, each tool profile, the
unchanged tools of a delegated child and of a root session that allows
delegation, the rejected combination, and both limits.

Epic acceptance: under `auto_deny`, a caller can start a session from inline
instructions with notes delivered in its first turn, read every turn's record,
and purge the session with exit proof, without a role file and without a person
present.

## EPIC-031: Session Activity Status

Status: `PLANNED`
Depends on: `EPIC-030`.

Goal: Give external observers one provider-neutral answer to whether a session
is working, waiting on them, finished, or failed, in the vocabulary that
terminal-hosted agents already report.

### TASK-119: Derive Activity Status in Core

Status: `PLANNED`
Depends on: `EPIC-030`.

Compute each live session's activity status from durable events, following the
`TASK-107` state machine. Cover delegation and daemon restart recovery.

Verification: unit tests cover every transition; a recovery test covers restart.

### TASK-120: Expose Activity Status Through the API, MCP, and CLI

Status: `PLANNED`
Depends on: `TASK-119`.

Add the status to the session snapshot, emit an event on each transition,
return it from the MCP session tools, and add a CLI query. The change is
additive, and the lifecycle `status` is unchanged. Synchronize
`docs/protocol/openapi-v2.yaml` and `docs/protocol/mcp-v2.md`.

Verification: API, MCP, and CLI tests cover the new surface; existing responses
keep every current field.

### TASK-121: Verify Status Parity Across the Three Drivers

Status: `PLANNED`
Depends on: `TASK-120`.

Run one scenario set against all three drivers and assert that each produces
the same status sequence.

Verification: the parity tests pass against the three fakes; an authorized
opt-in live run confirms them.

Epic acceptance: the same scenario yields the same activity status sequence on
`codex-app`, `agy-acp`, and `claude-wire`, and Gul needs no change to keep
working.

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
API, not the MCP server. It integrates once, after all three drivers are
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
