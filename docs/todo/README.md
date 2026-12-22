# Dolgorae Work Dossiers and TODO Candidates

This directory indexes future epic-sized candidates and temporary execution
dossiers (`Detailed SOT`) created or adopted for active roadmap epics.

- [docs/roadmap/README.md](../roadmap/README.md) remains the sole owner of
  adopted epic/task identity, ordering, dependencies, lifecycle vocabulary, and
  delivery status.
- An unadopted `TODO-*.md` file owns no roadmap identity or lifecycle state.
- When an adopted epic closes, promote its durable behavior, architecture,
  decision, and operational outcomes into their canonical owners and remove a
  temporary dossier only during its last consumer epic's closeout.

## Active Work Dossiers

| Dossier | Consumer Epic | Scope Summary |
| --- | --- | --- |
| [TODO-TEST-PYRAMID-HARDENING.md](TODO-TEST-PYRAMID-HARDENING.md) | `EPIC-041` | Zero-behavior-change testability seams (`dolgorae-cli` async exit-code-preserving I/O & `CliEnv` seam inside existing `[[bin]]` target, `dolgorae-api::build_app_router`, targeted `test-support` driver timing builders), shared `dolgorae-spi` `test-support` `FakeDriver`/`FaultStub` (`ADR-002`), short-`/tmp` failure-preserving/pipe-draining test harnesses & in-memory `OnceLock` ZCode template, prose-match test elimination, 5-driver & CLI pyramid deduplication (`48 -> 40` test binaries), and unified-`--workspace` zero-overlap two-tier `Makefile`/`.gaori/tester.yaml` gates (`make test` routine `prepare -> unit -> int -> e2e` + exclusive heavy/closeout/release `make test-deploy` `deploy-unit -> deploy-int -> deploy-e2e`, keeping `unit`/`int` strictly network-free and placing heavy/external-LLM system verification in `test-deploy-e2e` behind fail-closed `DOLGORAE_LIVE_SMOKE=1`; `TASK-157`..`TASK-162`). |
