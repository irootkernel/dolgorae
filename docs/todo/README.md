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
| [TODO-PHASE1-CONSUMER-HARDENING.md](TODO-PHASE1-CONSUMER-HARDENING.md) | `EPIC-040` | Pre-TIDE additive consumer hardening for Doksuri and Gul (`TASK-153`..`TASK-156`): opt-in unverified caller `mcp_servers` forwarding, macOS `PGID` zombie `EPERM` settle polling (`DF-V2-010`), interaction answer `expected_session_revision` OCC relaxation (`DF-V2-006`), single-turn final result endpoint, and `config.template.yaml`. |
