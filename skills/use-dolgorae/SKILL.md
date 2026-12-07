---
name: use-dolgorae
description: "Use Dolgorae v2 safely through its local CLI, UDS HTTP/1.1 JSON+SSE daemon (`dolgorae serve`), or stdio MCP server (`dolgorae mcp`) when explicitly asked to inspect, configure, operate, diagnose, or recover Dolgorae state. Ground every action in the exact binary and advertised runtime capabilities; do not activate for generic code review or merely because a repository contains Dolgorae files."
---

# Use Dolgorae (v2)

Dolgorae v2 is a local, multi-provider, durable agent actor control layer
supporting Tier-1 structured CLI drivers (`codex-app`, `claude-wire`,
`agy-acp`).

> **Legacy v0.1.4 notice**: The prior Codex-only gRPC v0.1.4 CLI and protocol
> moved to branch `legacy/v0.1.4` (`b083146`). Do not invoke removed v0.1.4
> subcommands (`workspace inspect`, `profile`, `run`, `review`, `engagement`)
> against a v2 binary.

## Current Stage Status

Dolgorae v2 Stage 1 (`EPIC-025`: `TASK-099` through `TASK-103`) and Stage 2 Gul
migration (`EPIC-026`: `TASK-104`) completed across the original 8 crates; the
workspace expanded to 9 crates in `TASK-108` by adding the shared
`dolgorae-driver-runtime` crate for `EPIC-028` and later driver work.
`dolgorae serve` (independent UDS HTTP/1.1 JSON+SSE daemon with
`LOCAL_PEERCRED` auth; fixed `~/.dolgorae` default home, with explicit
`--home`/`--socket` selecting a separate same-user instance), `dolgorae mcp
[--scoped]` (External Host 15-tool mode and Scoped Actor 7-tool mode), and
human-readable or `--json` CLI subcommands (`version`, `driver list|doctor`
with top-level `drivers` alias for `driver list`, `role list|show`,
`session ...` including `--context-ref` creation refs and `--workspace` /
`--context-ref` list filters, `workspace lease|transfer|release`, `artifact
read`) are implemented. Only `dolgorae session start` reads ambient
`AQUARIUM_CONTEXT` (merging explicit `--context-ref` values first);
`dolgorae serve` and `dolgorae mcp` never read it, and model-facing MCP tool
results omit `context_refs` under `ADR-003` (`D11`).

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
  pre-turn attach verification, tool count and sandbox-boundary reporting, the
  MCP `allow` rule, and `env` secret redaction (`TASK-126`), `read_roots`
  validation, canonicalization, effective reporting, and `required`/`optional`
  handling (`TASK-135`), extended durable `tool_activity` records (`TASK-136`),
  and shared constraint conformance plus isolated live `codex-cli 0.172.0`
  verification and version qualification (`qualified_versions: ["0.172.0"]`,
  `TASK-127`).
- `agy-acp`: offline fake-stdio tests, direct live CLI protocol
  characterization (`TASK-105`), shared runtime port (`TASK-112`), base
  contract conformance (`TASK-113`), session constraint contract and shared
  constraint conformance (`TASK-133`), and authorized live `agy 1.5.25`
  verification and version qualification (`qualified_versions: ["1.5.25"]`,
  `TASK-114`; `write_scope`, `read_scope`, `read_roots`, `network_access`,
  `non_persistent_history`, `config_isolation` — with optional `-32000 Auth`
  unisolated fallback reporting all-`false`/`unverified` — `tool_surface`, and
  `supports_caller_mcp_attach_verification() == false` remain honestly
  unverified/fail-closed on `agy 1.5.25`; residual saved permission grants and
  file-backed OAuth isolation are tracked in `DF-V2-008`).
- `claude-wire`: offline fake-stdio tests, opt-in live `probe()` tests, direct
  live CLI protocol characterization (`TASK-105`), shared runtime port
  (`TASK-115`, populating `effective_settings().driver_binary`, child API-key
  scrubbing, and real `ExitProof`), base contract conformance (`TASK-116`,
  populating structured `DriverFeatures` and `SessionCapabilities`, enforcing
  Section 9 `output_schema_override` across Core and driver, reporting per-turn
  effort as `effort_applied: false`, extending interaction kinds, classifying
  errors preserving `native_code`, and passing all 10 shared base conformance
  scenarios), and pre-live session constraint enforcement (`TASK-134`: Claude
  billing/cloud env scrubbing across all spawns, pre-creation `claude auth
  status --json` plus post-creation `system/init` `usage_billed` kill-switch
  with core `effective_settings` snapshot persistence, constrained
  `--restricted`/`--tools`/`--add-dir`/`--setting-sources ""`/`--no-session-persistence`
  launch flags with unconstrained parity, pre-turn `mcp_status` attach
  verification + `--allowedTools` provider `allow`, `read_roots` write-denial
  across all approval policies, honest pre-live `config_isolation` `unverified`
  reporting, extended `ToolActivity`, and all 8 shared constraint conformance
  scenarios + negative controls); end-to-end live driver verification and
  qualified version registration (`TASK-117`) remain scheduled in `EPIC-030`.

Expanded ecosystem workflows (Haeryong and Aquarium playbooks) remain scoped to
`EPIC-032`.

## Safety and Authorization Boundaries

1. Confirm that the user explicitly requested a Dolgorae operation. Presence of
   this skill or a `.dolgorae/` directory never authorizes starting a daemon,
   launching external CLI sessions, using live accounts, mutating credentials,
   or cancelling active work.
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
