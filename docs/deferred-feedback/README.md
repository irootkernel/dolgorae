# Deferred Feedback

This file is the canonical owner for independent, non-blocking follow-up items
deferred during Dolgorae v2 development.

- Do not defer current correctness, security, or acceptance requirements here.
- Promote epic-sized follow-ups to `docs/roadmap/README.md`.

## Active Items

- **DF-V2-001 (Driver teardown `setsid` caveat)**: Child processes spawned inside provider sandboxes that invoke `setsid()` escape the driver's `process_group(0)` PGID boundary. The `Drop` reaper alignment formerly recorded here is promoted to `TASK-109`, `TASK-112`, and `TASK-115`.
- **DF-V2-005 (Daemon shutdown)**: Bound concurrent driver teardown + track in-flight HTTP tasks on SIGTERM shutdown, and add a dedicated stale-socket cleanup test. The shared `Store` transaction helper formerly recorded here is promoted to `TASK-118`.
- **DF-V2-006 (Live streaming `expected_session_revision` UX check)**: `TASK-104` completed Stage 2 Gul migration with no recorded verification outcome for this concurrency edge case. Re-verify during live multi-event interactive approval sessions (`EPIC-031` `TASK-121` cross-driver live parity or `EPIC-032` `TASK-122` / `TASK-132` consumer integration) whether strict `expected_session_revision` equality causes spurious `409 SNAPSHOT_CONFLICT` responses when concurrent durable events (such as `usage` or `tool_activity`) append between card display and user click; if reproduced, evaluate relaxing the check to `expected_interaction_revision` plus per-interaction revision.
- **DF-V2-007 (Resume future-drop cancellation safety)**: If a caller drops an in-flight `CoreEngine::resume_session` future after `take_live_session` closes the prior live driver handle and before `update_session_resumed` commits, the SQLite session row remains `active` without an attached live driver handle until daemon restart recovery or a subsequent explicit `resume`/`close`. (`EPIC-035` hardened `detach_active_session_tx` and `update_session_resumed` to preserve reserved-turn mailbox claims as `interrupted_unknown` and `interrupted` across detach and resume.) Re-evaluate cancellation of an in-flight resume future alongside `DF-V2-005` daemon shutdown and `EPIC-035` session lifecycle hardening.
- **DF-V2-008 (Agy `DF-V2-002` user permission grants and file-backed OAuth isolation residual)**: `TASK-114` live-verified `ReadOnly` `session/set_mode("default")` + `FileChangeApproval` hard-deny (including against a workspace `.agents/hooks.json` `PreToolUse` `{"decision":"allow"}` hook) and confirmed `--gemini-dir <tmp> --include-default-customizations=false` excludes `~/.gemini/config/` (rules, skills, plugins, ambient MCPs, user `hooks.json`) and restores outside-workspace `read_file` ACP prompting for both parent and `invoke_subagent` calls when Keychain supplies silent sign-in (whereas unisolated `~/.gemini` permitted outside-workspace reads without prompting). However, two `DF-V2-002` edges remain unresolved on `agy 1.5.25`: (1) real saved Agy user-level *write* permission grants ("Always Allow" for edits) were not seeded or tested under `--gemini-dir` (we never mutate `~/.gemini` user config during tests), and (2) when host OAuth relies on file-backed `~/.gemini/antigravity-cli/antigravity-oauth-token`, `--gemini-dir <tmp>` redirects `appDataDir` away from the token and fails `-32000: Authentication required` (`config_isolation: { value: true, required: false }` falls back once unisolated reporting all-`false`/`unverified`, while `required: true` stays fail-closed). Re-verify if a future `agy` release decouples customization isolation from OAuth token storage (`appDataDir`) or exposes an explicit no-saved-permissions flag.
- **DF-V2-009 (`list_turns` pagination, post-Turn-1 mailbox ack/pruning, and pre-dispatch turn cancellation separation)**: Three non-blocking follow-ups deferred out of `EPIC-035`: (1) `GET /v2/sessions/{session_id}/turns` and `dolgorae_turn_list` return `TurnListResponse { session_id, turns }` unpaginated to preserve backward compatibility for `TASK-128` callers; add bounded cursor pagination / a 4 MiB response guard cleanly under a backward-compatible additive API revision if very long sessions accumulate thousands of turns; (2) External Host mailbox messages posted after Turn 1 (`prior_turns > 0`, where first-turn framing no longer consumes `delivered_in_turn_id`) remain bounded at `max_mailbox_messages_per_session` (`256`) per session without an explicit acknowledgement or prune protocol. Add an explicit post-Turn-1 delivery/ack/prune API if long-lived unattended sessions require sending more than `256` External Host alerts after Turn 1; and (3) `detach`, `resume`, `close`, and `fail` preserve `delivered_in_turn_id` on any `'reserved'` turn uniformly to avoid redelivering dispatched turns, so an interruption or dropped `submit_turn` future before `send_turn` dispatch also leaves the reservation claimed and increments `prior_turns` (`at-most-once` across the reservation window). Add a pre-dispatch vs dispatched state split alongside future-drop hardening (`DF-V2-007`) if pre-dispatch interruption retry of Turn-1 mailbox framing is required later.

## Promoted Items

These items moved to `docs/roadmap/README.md`, which now owns their scope and
status.

| Item | Promoted to |
| --- | --- |
| DF-V2-001, `Drop` reaper alignment for `driver-claude-wire` and `driver-agy-acp` | `TASK-109`, `TASK-112`, `TASK-115` |
| DF-V2-002, Agy user-level permission settings under `ReadOnly` (residual tracked in active `DF-V2-008`) | `TASK-133`, `TASK-114` |
| DF-V2-003, driver crate line-budget headroom | `TASK-109`, `TASK-112`, `TASK-115` |
| DF-V2-004, `store.rs` modular split and edge hardening | `TASK-118` |
| DF-V2-005, shared `Store` transaction helper | `TASK-118` |
| DF-V2-010, macOS `PGID` teardown zombie `EPERM` settle polling | `TASK-154` |
