# Provider Differences

Dolgorae drives five agent CLIs through one API, but they do not all offer the
same functions or behave the same way. This document records what differs. Use it
to choose a provider, or to find out why one session behaves differently from
another.

It is the single maintained comparison between providers. Other documents own the
details behind it:

- [specs/README.md](../specs/README.md) owns the required behavior of each
  session constraint (§13) and of each driver feature.
- [drivers-v2.md](drivers-v2.md) owns the protocol mapping of each driver
  (§1–§3b) and the live observations (§4.1–§4.5).

## 1. Scope and How to Read

The statements apply to provider CLI versions meeting each driver's minimum
qualified version (`>= minimum_version`). Older or pre-release versions are
unqualified and can behave differently.

| Provider | Driver | Minimum Version |
| --- | --- | --- |
| Codex | `codex-app` | `codex-cli >= 0.179.0` |
| Agy | `agy-acp` | `agy >= 1.6.2` |
| Claude | `claude-wire` | `claude >= 2.1.356` |
| Grok | `grok-acp` | `grok >= 2.0.21` |
| ZCode | `zcode-app` | `zcode >= 0.18.4` |

A session reports each effective setting with one of these evidence levels:

- `provider_reported`: the provider CLI/protocol confirmed the effective value.
- `dolgorae_enforced`: Dolgorae enforced and verified the effective value (or
  the safe empty state such as `read_roots: []`).
- `unverified`: neither the provider nor Dolgorae can guarantee or verify the
  constraint. When requested with `{ required: true }`, Dolgorae fails closed
  with `501 DRIVER_UNSUPPORTED`; when requested with `{ required: false }` or
  omitted, the session proceeds best-effort and records
  `evidence: "unverified"` on `effective_settings`. `config_isolation` Group 2
  (instructions, memory, skills) is the exception: it is only reported and never
  fails a request.

Two more words describe what is known:

- `unsupported`: fails closed (`501 DRIVER_UNSUPPORTED`) regardless of runtime
  observation (for example, `CoreEngine` default pre-spawn rejection of caller
  `mcp_servers` when `supports_caller_mcp_attach_verification() == false` and
  `require_mcp_attach_verification` is explicitly `true`, or requesting
  `web_search: { value: false, required: true }` on `agy-acp` or `grok-acp`).
- `unobserved`: no live run has shown this behavior. The statement comes from the
  driver code or the provider's schema.

**Maintenance rule**: update this document whenever any driver changes constraint
enforcement, `DriverFeatures`, `supports_caller_mcp_attach_verification()`,
`MINIMUM_VERSION`, or a behavior listed in §4.

## 2. At a Glance

For a constraint, `yes` means that a request with `required: true` can succeed.
The numbers refer to the notes below the table, and §5 has the exact conditions.

| Function | Codex | Agy | Claude | Grok | ZCode |
| --- | --- | --- | --- | --- | --- |
| Limit writes (`write_scope`) | yes | no | yes (1) | no | conditional (2) |
| Limit reads to the workspace (`read_scope`) | no | no | yes (1) | no | no |
| Extra read-only directories (`read_roots`) | no | no | yes (1) | no | conditional (2) |
| No network (`network_access: false`) | yes | no | yes (1) | no | conditional (3) |
| Restrict built-in tools (`tool_surface`) | yes (4) | no | yes | no | conditional (3) |
| Turn web search off (`web_search: false`) | yes | no | yes | no | conditional (3) |
| Remove user hooks, plugins, and MCP servers (`config_isolation`) | yes | no | yes | no | yes, but the session cannot be resumed |
| No transcript written by the provider (`non_persistent_history`) | yes | no | yes | no | no |
| MCP servers supplied by the caller | yes (verified) | unverified by default (6) | yes (verified) | unverified by default (6) | unverified by default (6) |
| Structured output (`output_schema`) | native, can change per turn | prompt + validation | native, fixed at session start | prompt + validation | prompt + validation |
| Change `effort` for one turn | yes | yes | no | yes | yes |
| Resume a closed session | yes, unless non-persistent | yes | yes, unless non-persistent | yes | yes, unless isolated |
| Approve for the whole session | yes | not offered by `1.5.25` | no | yes | no |
| Structured questions to the user | yes, `unobserved` | no | yes, `unobserved` (5) | no | yes (5) |
| Send an image as an image | yes | no, path only | no, path only | no, path only | no, path only |
| Delete workspace files with a file tool | yes | no | no | no | no |
| Report cost in USD | only if Codex sends it | only if Agy sends it | yes | only if Grok sends it | no |

1. The agent then has no shell and no `WebFetch`, because the driver starts Claude
   with `--restricted`. Not available with `tool_surface: full` or when Claude
   reports a sandbox fault.
2. Needs `config_isolation` and a tool surface without the shell (`Bash`) and
   subagents (`Agent`).
3. Needs `config_isolation`, unless only read and search tools remain and no MCP
   server is injected. Subagents are removed in both cases. `network_access: false`
   also removes the shell and `WebFetch`.
4. `native_tools: none` also needs a read-only session, because Codex keeps its
   file editing tool otherwise.
5. Not when `tool_surface` is `none` or `workspace_files`, because the question
   tool is then not in the tool list.
6. Omitting `require_mcp_attach_verification` or passing `null` defaults to the
   selected driver's `caller_mcp_attach_verification` capability (`false` on
   Agy, Grok, and ZCode, forwarding caller `mcp_servers` at launch with
   `effective_settings.mcp_servers.evidence = "unverified"`, where
   `attached: true` = declared-and-forwarded and `tool_count: 0` = unknown).
   Explicit `require_mcp_attach_verification: true` fails closed (`501`). On
   ZCode (`0.18.x >= 0.18.4, < 0.19.0`), non-empty `mcp_servers` forces
   `ToolList::Deny` (note 3)
   and requires server names matching `[A-Za-z0-9_-]+` without `__` or
   leading/trailing `_`; on Agy, the flat `mcp_<server>_<tool>` prefix-collision
   residual applies when Group 1 `config_isolation` is not active.

Agy and Grok cannot guarantee any of the safety constraints in the first eight
rows. With `required: false` their drivers still do what they can, for example
deny file changes that ask for approval, but the result is `unverified`.

## 3. Choosing a Provider

| You need | Use |
| --- | --- |
| Reads that stay inside the workspace | Claude, without a shell. No other provider can enforce it. |
| Writes that stay inside the workspace | Codex, which keeps its shell in the OS sandbox, or Claude without a shell. ZCode only isolated and without the shell and subagents. |
| Shell commands inside an OS sandbox, without a question for each one | Codex with `auto_approve_scoped` (§4.4). |
| Extra directories that the agent can read but not change | Claude, without a shell. ZCode only isolated and without the shell and subagents. |
| No conversation transcript written by the provider | Codex, where subagents then fail to start, or Claude. The session cannot be resumed. Dolgorae still stores turns and answers in its own database. |
| Your own MCP servers in the session | Codex or Claude for verified attachment; Agy, Grok, or ZCode with `require_mcp_attach_verification` omitted, `null`, or `false` (default unverified launch-time forwarding). |
| A native schema that can change in every turn | Codex. |
| A different `effort` in every turn | Any provider except Claude. |
| Image input | Codex. |
| A cost figure | Claude. |

## 4. Behavior Differences

These differences are not visible in the constraint results of a session.

### 4.1 Setup and Login

Dolgorae supports subscription logins only. Every driver rejects a login that it
recognizes as usage-billed and strips only its own provider auth and endpoint
override variables from the CLI environment (`TASK-163`, `ADR-006` Decision 1):
`OPENAI_API_KEY` on Codex; `ANTHROPIC_API_KEY`, `CLAUDE_API_KEY`,
`ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX`, and
`CLAUDE_CODE_USE_FOUNDRY` on Claude; `GEMINI_API_KEY`, `GOOGLE_API_KEY`, and
`GOOGLE_GENAI_USE_VERTEXAI` on Agy; `XAI_API_KEY` and `CURSOR_API_KEY` on Grok;
and `ZCODE_*`, `ZAI_*` variables containing `_OAUTH_` or ending in `_BASE_URL`
(covering `ZAI_OAUTH_ORIGIN` as well as `ZAI_PRODUCTION_OAUTH_*`), and
`BIGMODEL_*` ending in `_BASE_URL` on ZCode (while ZCode's decryption helper
keeps `env_clear()`). Other providers'
keys and runtime variables such as `NODE_OPTIONS`, `VERCEL_OIDC_TOKEN`, and
`AI_GATEWAY_API_KEY` are preserved for child workspace commands. A login that a
driver cannot classify is reported as `unknown`, except on ZCode, which accepts
only the login named below.

| Provider | Login that is checked | Executable override |
| --- | --- | --- |
| Codex | ChatGPT login, from `account/read` | `DOLGORAE_CODEX_BIN` |
| Agy | Subscription tier, from `session/new` | `DOLGORAE_AGY_BIN` |
| Claude | `claude auth status --json`, and again when the first turn starts | `DOLGORAE_CLAUDE_BIN` |
| Grok | `grok whoami --format json` and `grok about --json` | `DOLGORAE_GROK_BIN` |
| ZCode | Z.AI Individual Coding Plan selected in ZCode Desktop | `DOLGORAE_ZCODE_BIN`, `DOLGORAE_ZCODE_APP_BUNDLE` |

ZCode has requirements that the others do not have (`ADR-005`):

- It needs an installed ZCode Desktop on macOS with Apple silicon.
- The driver checks the code signature of the app using an in-memory content-hashed
  `BundleFingerprint` cache (revalidating live SHA-256 digests of the launcher,
  catalog, `keyring.darwin-arm64.node`, and `zcode.cjs` before every reuse, and
  re-running `codesign` on any mismatch or failure; `TASK-164`).
- Under `DOLGORAE_ZCODE_BIN`, Keychain-encrypted (`enc:v2:os:`) credentials are
  refused on start, resume, and mid-session re-authentication with `Auth` /
  `override_keychain_disallowed` (`TASK-164`, no bypass env var). Plaintext
  credentials in isolated `HOME` fixtures remain supported.
- The driver retains up to 8 deduplicated dropped `PlanKey` values (`Zeroizing`)
  for scrubbing events, JSON-RPC errors, and app-server `stderr` tails (`<= 64 KiB`
  lines / `<= 8 KiB` tail, scrubbed against keys, `DOLGORAE_ACTOR_TOKEN`, and
  multi-line/JSON-escaped `mcp_servers[*].env`), while helper failures stay
  fixed-text allowlisted (`TASK-164`).
- The driver reads the stored plan key and gives it to ZCode on request. An
  invalid key is therefore found only in the first turn.
- Only models of the Coding Plan can be selected.

### 4.2 Model, Effort, and Instructions

**Model.** The model is chosen when a session starts or resumes. A turn request
has no `model` field. This is also true for Codex, although its driver reports
`model_scope: per_turn`, because that describes the Codex protocol.

**Effort for one turn.** The `effort_scope` value does not show the whole
difference: Claude reports `session` like Agy, Grok, and ZCode, but only Claude
ignores the request.

| Provider | What happens to `effort` in a turn request |
| --- | --- |
| Codex | Applied to that turn. |
| Agy, Grok, ZCode | The driver changes the level of the session. The next turn without `effort` restores the original level. `effort_applied` is `false` if the provider does not accept the level. |
| Claude | Not applied. The turn runs with the level of the session and reports `effort_applied: false`. |

**Role instructions and output schema.** Each provider receives them in a
different place.

| Provider | Role instructions | Output schema of the session |
| --- | --- | --- |
| Codex | Developer instructions | Native, sent with each turn |
| Agy | Appended to the system prompt | Appended to the system prompt |
| Claude | Appended to the system prompt | Native, set at launch |
| Grok | Text before the first prompt after a start or resume | Text before the same first prompt |
| ZCode | Text before the first prompt after a start or resume | Text in every prompt |

Dolgorae validates the final answer itself only when the provider does not enforce
the schema: on Agy, Grok, and ZCode, and on Claude for a schema that a single turn
supplies. A mismatch fails the turn with `OUTPUT_SCHEMA_MISMATCH`.

### 4.3 Attachments

Turns sent through HTTP or MCP can have attachments; the `dolgorae` command line
sends none.

- **Codex** receives a file with an `image/*` media type as an image. Any other
  file is named in the prompt as `[attachment: <path>]`.
- **Agy, Claude, Grok, and ZCode** receive only a list of paths in the prompt
  ("Attached files:"), also for images. The agent has to open the file itself, so
  a file outside the workspace can need an approval or be refused.

### 4.4 Approvals

**Choices.** `Allow once` and `Deny` exist everywhere.

| Provider | Allow for the session |
| --- | --- |
| Codex | Offered for commands, file changes, and permission requests. Live use is `unobserved`. |
| Agy | Passed on if Agy offers it. `1.5.25` offered only allow once and reject once. |
| Claude | Never offered. |
| Grok | Offered, because Grok sends `allow_always`. |
| ZCode | Never offered. The driver never gives ZCode a lasting permission. |

On Codex, answering a command request with `cancel` also interrupts the turn.

**Commands under `auto_approve_scoped`.** No driver approves a command by itself
when the provider asks. The request is denied. The providers differ in when they
ask:

- **Codex** runs commands in its OS sandbox. Under this policy the driver sends
  `on-request`, so commands that stay in the sandbox ran without a question
  (live). Under `interactive` and `auto_deny` it sends `untrusted`.
- **Agy, Claude, Grok, and ZCode** ask for shell commands, so such a command is
  denied (`unobserved` for Claude). Use `interactive` if the agent has to build or
  run tests. Some commands can start without a question: on ZCode, `cat` did
  (live).

**Read-only sessions.** `access: read_only` blocks file changes everywhere, but
not in the same way.

| Provider | How writes are blocked | Can an approved shell command write? |
| --- | --- | --- |
| Codex | OS sandbox | no |
| Agy | Mode that asks for approval; the driver denies file changes | yes |
| Claude | `Edit`, `Write`, `NotebookEdit`, and `MultiEdit` are removed | yes |
| Grok | Mode that asks for approval; the driver denies file changes | yes |
| ZCode | `Write` and `Edit` are removed | yes |

To close this gap, require `write_scope: none`. Claude then also removes the
shell. ZCode needs `config_isolation` and a tool surface without the shell and
subagents. Agy and Grok refuse the request.

**After a denial.** Codex, Claude, and ZCode let the model explain and then finish
the turn normally. Agy finishes the turn without any answer text. Grok ends the
turn as `cancelled`, which the driver reports as `completed`, because nobody
interrupted the turn. When such a turn has no final answer, its turn record shows
`completed_after_denial` instead of a normal completion (specs §14.1).

### 4.5 Questions to the User

| Provider | Structured question (`user_question`) |
| --- | --- |
| Codex | From `item/tool/requestUserInput`; `unobserved` |
| Agy | No mapping in the driver |
| Claude | From `AskUserQuestion`; `unobserved` |
| Grok | No mapping in the driver |
| ZCode | From `AskUserQuestion`; observed live |

On Agy and Grok a question can only appear as normal answer text, so the session
does not become `blocked` with `blocked_kind: question`. The automatic approval
policies refuse questions on every provider.

### 4.6 Events, Usage, and Errors

| Information | Codex | Agy | Claude | Grok | ZCode |
| --- | --- | --- | --- | --- | --- |
| `delta` events while a tool runs | with output text | without output text | none | without output text | none |
| Exit code of a command | yes | only if Agy sends it | never | only if Grok sends it | never |
| `summary` of a finished command | its output | title of the call | first 256 characters of the output | title of the call | only the error text of a failed call |
| Web search results | query and addresses | query only | query and addresses | `unobserved` | query and addresses |
| Reasoning text | `unknown` events, `unobserved` | `unknown` events | dropped | dropped | dropped |

No provider has a normalized event for reasoning text. `unknown` events are sent
live only and are not stored.

**Usage.**

- Codex: the driver reads `tokenUsage.total`. Whether this counts one turn or the
  whole thread is `unobserved`, so do not add up the values of several turns.
- Claude reports `total_cost_usd`. ZCode never reports a cost.

**Errors.** Quota and rate-limit errors were not provoked on any provider, so the
classification below is `unobserved` for them.

- Codex, Agy, and Grok: by error code. An unknown code becomes
  `provider_error_unknown`. Agy and Grok also use the message text of JSON-RPC
  `-32000` to recognize a missing login.
- Claude: by error code, or by message text when the code is missing or generic.
- ZCode: by the reason that it reports. `rate_limited` means an exhausted quota
  when ZCode marks it as not retryable, and a temporary limit otherwise. While
  ZCode repeats a failed model request, the session gets an error event with
  `will_retry: true`.

### 4.7 Limits of a Single Provider

- **Codex**: subagents fail to start in a session with `non_persistent_history`.
- **Claude**: names of injected MCP servers can contain only ASCII letters,
  digits, `-`, and single `_` characters that are not at the start or end.
- **Grok**: if another process still holds the session, a resume is tried again up
  to 60 times, 500 ms apart (up to 30 s).
- **ZCode**: a prompt or role that starts with `/rewind` or `/fork` is refused in
  write- or `read_roots`-constrained sessions (`read_only`, `write_scope`, or
  non-empty canonical `read_roots`), because ZCode would change workspace files
  without asking. Unconstrained `workspace_write` sessions allow `/rewind` and
  `/fork` without prepending `output_schema` (`TASK-164`).
- **ZCode**: a resume always sets the mode to `build`, also when the session was
  last used in another mode in ZCode Desktop.

## 5. Constraint and Capability Matrix

This matrix shows what each driver currently enforces, reports as `unverified`, or
rejects with `501 DRIVER_UNSUPPORTED`. It is derived from the live CLI
observations in [drivers-v2.md](drivers-v2.md) §4.1–§4.5 and each driver's
`AgentDriver` / `DriverSession` implementation.

Notes for the `driver-zcode-app` column, which is implemented under `ADR-005`
(`TASK-150`) and verified live (`TASK-151`):

- "Isolated" means a session that requests `config_isolation`.
- "Without" a tool means that it was removed by an exact `toolAllowlist`, or by a
  `toolDenylist` on strict 3-part SemVer `0.18.x (>= 0.18.4, < 0.19.0)` (bounded
  catalog-stability residual; `toolCount` is checked secondarily only for
  allowlists and enforced isolated empty-MCP denylists); a denylist outside that
  range does not count, for `write_scope` and `read_roots` too.
- The driver uses an allowlist only when nothing but `Glob`, `Grep`, `Read`, and
  `WebSearch` remains and no MCP server is injected, because ZCode never asks for
  a tool that an allowlist names ([drivers-v2.md](drivers-v2.md) §3b).
- For its `auth_mode`, `provider_reported` means the login selected in ZCode's own
  settings plus a matching stored credential, because the protocol has no auth
  report.

| Setting / Capability | `driver-codex-app` (`codex-cli >= 0.179.0`) | `driver-agy-acp` (`agy >= 1.6.2`) | `driver-claude-wire` (`claude >= 2.1.356`) | `driver-grok-acp` (`grok >= 2.0.21`) | `driver-zcode-app` (`zcode >= 0.18.4`) |
| --- | --- | --- | --- | --- | --- |
| `minimum_version` | `"0.179.0"` | `"1.6.2"` | `"2.1.356"` | `"2.0.21"` | `"0.18.4"` |
| `auth_mode` (pre-creation) | `provider_reported` (`account/read`; scrubs `OPENAI_API_KEY`; rejects `apiKey`; `unknown`/`unverified` on `-32601` or unrecognized type) | `provider_reported` (`session/new` `_meta.antigravity.tier` / auth keys; scrubs `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `GOOGLE_GENAI_USE_VERTEXAI`; rejects `usage_billed`; `unknown`/`unverified` if omitted/ambiguous) | `provider_reported` (`claude auth status --json`; scrubs 6-key `CLAUDE_ENV_DENYLIST`; rejects `usage_billed` pre-creation + post-creation `system/init` kill-switch with core snapshot persistence; `unknown`/`unverified` if unavailable/unrecognized) | `provider_reported` (`grok whoami --format json` + `grok about --json`; scrubs `XAI_API_KEY` + `CURSOR_API_KEY`; rejects `usage_billed`; `-32000` -> `Auth`; `unknown`/`unverified` if unavailable) | `provider_reported` (ZCode's selected plan and plan credential; scrubs `ZCODE_*`, `ZAI_*` containing `_OAUTH_` or ending in `_BASE_URL`, and `BIGMODEL_*` ending in `_BASE_URL`; every other login is rejected with `Auth`; an invalid key appears only on the first turn, and real expiry is `unobserved`) |
| `write_scope` (`none`, `workspace_only`) | `provider_reported` (`readOnly`, or `workspaceWrite` with `excludeSlashTmp`, `excludeTmpdirEnvVar`, and `writableRoots` inside `cwd`) | `unverified` (`--sandbox` allows `/tmp` & `$TMPDIR` shell writes; native `write_file` runs outside terminal sandbox; ACP omits sandbox report) | `dolgorae_enforced` (`--restricted` confines file tools to workspace and refuses `/tmp` & outside writes + `--disallowedTools` for `none`; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (top-level `--sandbox` does not enforce confinement inside `agent stdio`; under `ReadOnly`, selects the first advertised mode in order `read-only`, `read_only`, `ask`, `plan`, `default` (`ask` on live `2.0.21`) + driver hard-deny on `FileChangeApproval`) | `dolgorae_enforced` when isolated and without `Bash` and `Agent` (`none` also removes `Write` and `Edit`; `workspace_only` denies `Write` and `Edit` prompts outside the workspace by canonical path); otherwise `unverified` |
| `read_scope` (`workspace_only`) | `unverified` (outside-workspace and `/tmp` reads follow OS permissions) | `unverified` (unisolated `~/.gemini` allowed prompt-free outside reads; `--gemini-dir` restores `acp:read` prompts, but no enforceable contract) | `dolgorae_enforced` (`--restricted` confines file reads to workspace + `--add-dir` and refuses outside reads; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (no enforceable read-scope boundary under `agent stdio`) | `unverified` (outside reads never prompt) |
| `read_roots` (non-empty list) | `unverified` (`features.read_roots = false`; `[]` is `dolgorae_enforced([])`) | `unverified` (`features.read_roots = false`; `[]` is `dolgorae_enforced([])`; best-effort `--add-dir` + driver write deny under `required: false`) | `dolgorae_enforced` (`features.read_roots = true`; `--restricted` + `--add-dir` for prompt-free reads + driver-side `FileChangeApproval` hard-deny across all policies; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (`features.read_roots = false`; `[]` is `dolgorae_enforced([])`; driver hard-denies `FileChangeApproval` writes targeting `read_roots`) | `dolgorae_enforced` when isolated and without `Bash` and `Agent` (`additionalDirectories` + hard-deny of `Write` and `Edit` prompts; `[]` is `dolgorae_enforced([])`); otherwise `unverified` |
| `network_access` (`false` / `true`) | `provider_reported` (`sandbox.networkAccess`; `unverified` if omitted) | `unverified` (no network flag/ACP report; `--sandbox` network blocking depends on `--gemini-dir` vs host `~/.gemini` settings) | `dolgorae_enforced` (`--restricted` + shell/`WebFetch`/`Agent` removed when `false`; `unverified` if `tool_surface: full` or sandbox fault) | `unverified` (no enforceable network-disable control in `agent stdio`) | `dolgorae_enforced` for `false` with an exact `toolAllowlist` (only prompt-free tools remain), or with a `toolDenylist` when isolated on strict `0.18.x (>= 0.18.4, < 0.19.0)`; removes `Bash`, `WebFetch`, `Agent`, and plugin tools, and `WebSearch` unless `web_search: true`; otherwise `unverified` |
| `non_persistent_history` (`true`) | `provider_reported` (`features = true`; `thread.ephemeral`; sub-agents fail on ephemeral threads) | `unverified` (`features = false`; no ephemeral mode on `agy 1.5.25`) | `dolgorae_enforced` (`features = true`; `--no-session-persistence`; sets `session_capabilities.resume = false`; `--resume` fails with `No conversation found`) | `unverified` (`features = false`; no ephemeral mode on `grok 2.0.21`) | `unverified` (`features = false`; no such mode) |
| `tool_surface` | `dolgorae_enforced` (`enforcer: provider`; `unverified` if ambient MCP discovery fails or `none` conflicts with non-RO `write_scope`) | `unverified` (`enforcer: dolgorae`; no native tool removal; `read`, `search_web`, `invoke_subagent` start unprompted) | `dolgorae_enforced` (`enforcer: provider`; `--restricted` + exact `--tools` list including `--tools ""` for `none`; `unverified` on sandbox fault) | `unverified` (`enforcer: dolgorae`; top-level `--tools` does not remove built-in tools inside `agent stdio`) | `dolgorae_enforced` (`enforcer: provider`; exact `toolAllowlist` when only prompt-free tools remain, empty for `none`; or, with `Write`, `Edit`, or the mailbox server, an isolated `toolDenylist` without `Agent` on strict `0.18.x (>= 0.18.4, < 0.19.0)`, with secondary `toolCount` check when `mcp_servers` is empty); any other denylist is `unverified` |
| `config_isolation` Group 1 (hooks, plugins, user MCPs; gates `required: true`) | `dolgorae_enforced` (`isolated: true` when ambient MCP discovery succeeds; `unverified` if discovery fails/truncates) | `unverified` (workspace `.agents/hooks.json` still runs; file OAuth fails `-32000 Auth` under `--gemini-dir`; `DF-V2-008`) | `dolgorae_enforced` (`isolated: true`; `--setting-sources ""` + `--strict-mcp-config` removes hooks, user MCPs, user/marketplace plugins, and hosted `claude.ai` connectors leaving only `@builtin`; cross-checked on `system/init`) | `unverified` (`GROK_HOME` does not suppress user hooks or ambient user MCPs in `grok 2.0.21`) | `dolgorae_enforced` (private `HOME` + `plugins.enabled: false`; costs resume) |
| `config_isolation` Group 2 (instructions, memory, skills) | `isolated: false` (`memory_removed: true`, `instructions_removed: false`, `skills_removed: false`; `provider_reported` when observed, else `unverified`) | `unverified` (`isolated: false`; `--gemini-dir` excludes `~/.gemini/config/` under Keychain, falls back unisolated on optional `-32000 Auth`) | `unverified` (`isolated: true`, `instructions_removed: true`, `memory_removed: true`, `skills_removed: true`; actively disabled via `--setting-sources ""` + `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`, but `claude 2.1.339` omits protocol-level instruction/memory confirmation) | `unverified` (`isolated: false`; no isolation confirmation in `agent stdio`) | `unverified` (private `HOME` drops user-level files; workspace instructions not characterized) |
| `web_search` & `web_tool_mode` | `provider_reported` (`true`/`false`; `search_and_fetch`) | `provider_reported(true)` only (`search_only`); `web_search: false` is `unsupported` under `required: true` (`unverified` mismatch under `required: false`) | `dolgorae_enforced` (`true`/`false`, `web_tool_mode: search_only`; `WebFetch` removed under `--restricted`; 3-way decoupled; degrades only `web_search` to `unverified` if provider forces `WebSearch` under `optional(false)`) | `provider_reported(true)` only (`web_tool_mode: unknown`); top-level `--disable-web-search` not verified in `agent stdio`, so `web_search: false` fails closed under `required: true` (`unverified` mismatch under `required: false`) | `dolgorae_enforced` (`true`, or `false` by removing `WebSearch` under the tool-list conditions of `tool_surface`, otherwise `unverified`; `search_only`; `ToolActivity` query from the `tool_call` input, URLs extracted from the result text; with `WebFetch` as a separate tool that asks for approval, except for ZCode's built-in list of documentation sites) |
| Caller `mcp_servers` attach verification | `provider_reported` (`features.caller_mcp_attach_verification = true`; `mcpServerStatus/list` + `tool_count`; `mcp_allow_enforcer: dolgorae`) | `unverified` when `require_mcp_attach_verification` is omitted, `null`, or `false`; explicit `true` → `501` (`features.caller_mcp_attach_verification = false`; silent `allow_once` verified directly; flat `mcp_<server>_<tool>` prefix residual) | `provider_reported` (`features.caller_mcp_attach_verification = true`; bounded pre-turn `mcp_status` polling past `"pending"` + `tool_count`; provider-enforced `--allowedTools mcp__<server>__*`, `mcp_allow_enforcer: provider`) | `unverified` when `require_mcp_attach_verification` is omitted, `null`, or `false`; explicit `true` → `501` (`features.caller_mcp_attach_verification = false`; `session/new` connects MCPs asynchronously; silent `allow_once` matches `MCPTool` `<server>__<tool>`) | `unverified` when `require_mcp_attach_verification` is omitted, `null`, or `false`; explicit `true` → `501` (`features.caller_mcp_attach_verification = false`; `mcp/list` reports its own connection; non-empty `mcp_servers` switches to `ToolList::Deny` + `validate_mcp_server_names`) |
| `output_schema` | `native_per_turn` (`native_enforcement: true`, `provider_reported`) | `prompt_validated` (`native_enforcement: false`, `dolgorae_enforced`) | `native_session_only` (`--json-schema` at launch: `provider_reported`, `native_enforcement: true`; conflicting per-turn override fails `400`; unbound per-turn override uses prompt guidance + Core validation: `dolgorae_enforced`, `native_enforcement: false`) | `prompt_validated` (`native_enforcement: false`, `dolgorae_enforced`) | `prompt_validated` (`native_enforcement: false`, `dolgorae_enforced`) |
| `model_scope` / `effort_scope` | `per_turn` / `per_turn` | `session` / `session` (turn-level overrides restore session baseline) | `session` / `session` (per-turn `effort` reports `effort_applied: false` without failing) | `session` / `session` (`session/set_model`, `session/set_config_option("reasoning_effort")`) | `session` / `session` (`session/setModel`, `session/setThoughtLevel`) |
| `resume` / `workspace_file_deletion` | `true` (non-ephemeral) / `true` | `true` / `false` (no native file-delete tool) | `true` (non-ephemeral) / `false` (no native file-delete tool) | `true` / `false` | `true`, but `false` for isolated sessions / `false` (no native file-delete tool) |

## 6. Unverified and Unsupported Functions by Provider

**`driver-codex-app` (`codex-cli >= 0.179.0`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `read_scope` | `unverified` (`required: true` → `501`) | Provider OS sandbox does not restrict outside-workspace or `/tmp` reads. | Reads follow OS permissions. Promote when Codex adds enforceable read-scope containment and reports it on `thread/start`. |
| `read_roots` (non-empty) | `unverified` (`features.read_roots = false`; `required: true` → `501`) | `thread/start` lacks a read-only directory mount parameter (`writable_roots` grants writes). | Proceeds without read-root allowlist enforcement (`[]` is `dolgorae_enforced([])`). Promote when Codex exposes native read-only roots. |
| `config_isolation` Group 2 (`instructions`, `skills`) | `isolated: false` (`provider_reported` when `instructionSources` and `skills/list` succeed; else `unverified`) | Per-thread config removes hooks, plugins, memory, and user MCPs (Group 1 passes `required: true`), while `~/.codex/AGENTS.md` and shared skills stay loaded. | Reports `loaded_instruction_sources` and `remaining_skills` truthfully. Promote when Codex supports per-thread disabling of global instructions and skills without losing auth. |
| Conditional `unverified` fallbacks | `unverified` on missing/failed provider RPC signals | `thread/start` omitting `sandbox`/`ephemeral`, `config/read` or `mcpServerStatus/list` failing/truncating, `tool_surface: none` under non-RO `write_scope` (`apply_patch` conflict), or `account/read` `-32601`/unrecognized `account.type`. | Fails closed under `required: true`; degrades truthfully to `unverified` under `required: false`. |

**`driver-agy-acp` (`agy >= 1.6.2`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `write_scope` | `unverified` (`required: true` → `501`) | `--sandbox` allows `/tmp` and `$TMPDIR` shell writes (`TMP_WRITE_RC=0`, `TMPDIR_WRITE_RC=0`), native `write_file` runs outside the terminal sandbox, and ACP omits effective sandbox status. | Passes `--sandbox`; under `ReadOnly`, selects `default` mode and hard-denies `FileChangeApproval`. Promote when Agy excludes `/tmp`/`$TMPDIR`, sandboxes native `write_file`, and reports effective sandbox state in ACP. |
| `read_scope` | `unverified` (`required: true` → `501`) | Unisolated `~/.gemini` settings allowed prompt-free outside-workspace `read_file` for parent and `invoke_subagent`; ACP exposes no enforceable read-scope contract. | Passing `--gemini-dir` restores `acp:read` prompts for parent and subagents; workspace and `--add-dir` reads stay prompt-free. Promote when Agy enforces and reports read-scope boundaries natively. |
| `read_roots` (non-empty) | `unverified` (`features.read_roots = false`; `required: true` → `501`) | No native read-only mount flag; non-sandboxed shell or unisolated user permission grants can bypass ACP prompts. | Passes `--add-dir` for prompt-free reads and hard-denies `FileChangeApproval` writes targeting `read_roots` (`[]` is `dolgorae_enforced([])`). Promote when Agy adds native read-only mounts enforced across shell and native tools. |
| `network_access` | `unverified` (`required: true` → `501`) | No dedicated network-disable flag or ACP report; `--sandbox` blocks shell egress in empty `--gemini-dir` (`EPERM`) but follows host `~/.gemini` settings when unisolated (`NET_RC=0`), and subagent network egress is `unobserved`. | Passes `--sandbox` when `network_access: false` is requested. Promote when Agy provides deterministic network blocking independent of user config and reports it in ACP. |
| `non_persistent_history` | `unverified` (`features.non_persistent_history = false`; `required: true` → `501`) | `agy 1.5.25` has no ephemeral/non-persistent session flag or ACP parameter. | Runs normal persistent resumable sessions. Promote when Agy adds a native non-persistent session mode. |
| `config_isolation` (Group 1 & Group 2) | `unverified` (`required: true` → `501`; residual tracked in `DF-V2-008`) | `--gemini-dir <tmp> --include-default-customizations=false` excludes `~/.gemini/config/` under Keychain auth, but workspace `.agents/hooks.json` still runs (`hooks_removed: false`), file-backed OAuth fails `session/new` with `-32000 Auth`, ACP omits removal status, and saved user `"Always Allow"` write grants under `--gemini-dir` remain unverified (`DF-V2-008`). | Under `optional(true)`, attempts `--gemini-dir` first and falls back once unisolated strictly on top-level `-32000 Auth` (reporting Group 1 & 2 all-`false` + `unverified`); never copies/symlinks OAuth token files. Promote when Agy disables workspace hooks, decouples file OAuth from `--gemini-dir`, and reports isolation state in ACP. |
| `tool_surface` | `unverified` (`required: true` → `501`) | No launch flag or RPC removes built-in tools; `read` (workspace/`--add-dir`), `search_web`, and `invoke_subagent` start without prompting. | Denies disallowed prompted tool categories via ACP permission callbacks (`enforcer: dolgorae`). Promote when Agy exposes native per-session tool removal/allowlists. |
| `web_search: false` | `unsupported` under `required: true` (`501`); `unverified` mismatch under `required: false` | Built-in `search_web` cannot be disabled (`web_tool_mode: search_only`). | Under `required: false`, proceeds with `web_search` marked `unverified` (`value: true`) without downgrading `tool_surface` or `network_access`. Promote when Agy adds a flag/RPC to disable `search_web`. |
| Caller `mcp_servers` attach verification | `unverified` when `require_mcp_attach_verification` is omitted, `null`, or `false`; explicit `true` → `501` (`features.caller_mcp_attach_verification = false`) | `session/new` silently accepts nonexistent MCP binaries, returns no attach status, and exposes only flat `mcp_<server>_<tool>` names without structured server identity. | Internal `"dolgorae"` mailbox MCP works by default; caller-declared MCPs forward at launch with `require_mcp_attach_verification: false` (`evidence: "unverified"`, flat prefix-collision residual without Group 1 isolation). Promote to verified when Agy reports structured per-server attach status and identity. |
| Native `output_schema` & `workspace_file_deletion` | `prompt_validated` (`native_enforcement: false`); `workspace_file_deletion: false` | ACP v1 lacks a native `outputSchema` parameter and Agy has no native file-delete tool. | Enforces strict JSON schema via appended system-prompt instructions + core validation (`dolgorae_enforced`). |

**`driver-claude-wire` (`claude >= 2.1.356`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `config_isolation` Group 2 (`instructions_removed`, `memory_removed`, `skills_removed`) | `isolated: true`, `evidence: "unverified"` (does not gate `required: true`; Group 1 is `dolgorae_enforced`) | `--setting-sources ""` + `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` removes `CLAUDE.md`/`AGENTS.md`, user/workspace/plugin skills, and the auto-memory system prompt section (verified live on `2.1.337` and `2.1.339`), while `claude 2.1.339` omits protocol-level confirmation of instruction and memory suppression on `initialize`/`system/init`. | Actively disables instructions, skills, and auto-memory and reports Group 2 honestly as `unverified`. Promote to `provider_reported` if a future Claude Code release reports instruction/memory sources explicitly on `system/init`. |
| `write_scope`, `read_scope`, `read_roots`, `network_access` when `tool_surface: full` or sandbox fault | `unverified` (`required: true` → `501`) | `--restricted` containment is only guaranteed when shell/unrestricted tools are absent and the provider does not report a sandbox fault (or leak `Bash`/`WebFetch` in `system/init`). | Falls back truthfully to `unverified` when `tool_surface: full` is requested, `initialize` reports `restricted: false`/`sandbox_enforced: false`, or post-turn `system/init` exposes `Bash`/`WebFetch`. |
| `config_isolation` Group 1 runtime downgrade | `dolgorae_enforced` pre-turn; downgrades to `unverified` on `system/init` leak | If a future CLI release leaks non-`@builtin` plugins, `mcp__claude_ai_*` hosted connectors, or undeclared `mcp_servers` in `system/init` despite `--setting-sources ""` + `--strict-mcp-config`, `reconcile_init_settings` downgrades Group 1 truthfully. | Persisted to the durable session snapshot on `TurnCompleted`/`SessionClosed`. |
| `web_search: false` when provider forces `WebSearch` | `unverified` mismatch (`required: true` → `501`) | If a provider version retains `WebSearch` despite `--tools`/`--disallowedTools`, `web_search: optional(false)` 3-way decoupling marks only `web_search` `unverified(true)` without downgrading `tool_surface`, `network_access`, or `config_isolation` (when `web_search` is omitted or `required: false` is not requested, undecoupled `tool_surface` and `network_access: false` also downgrade to `unverified`). | Fails closed under `required: true`; proceeds with honest `unverified` mismatch under `required: false`. |
| `workspace_file_deletion`, per-turn native `output_schema`, & per-turn `effort` | `workspace_file_deletion: false`; `output_schema: native_session_only`; `effort_scope: session` | Claude has no native file-delete tool, binds `--json-schema` at process launch, and applies `--effort` per session. | Conflicting per-turn `output_schema_override` fails `400`; unbound sessions use prompt guidance + Core JSON Schema validation; per-turn `effort` reports `effort_applied: Some(false)` without failing. |

**`driver-grok-acp` (`grok >= 2.0.21`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `write_scope`, `read_scope`, `network_access`, `tool_surface`, `web_search: false` | `unverified` (`required: true` → `501`) | Top-level `--sandbox`, `--tools`, `--disable-web-search`, `--no-subagents`, and `--no-memory` do not enforce confinement or remove built-in tools inside `grok agent --no-leader stdio`. | Under `ReadOnly`, selects the first advertised mode in order `read-only`, `read_only`, `ask`, `plan`, `default` (`ask` on live `2.0.21`) and hard-denies `FileChangeApproval`; denies disallowed prompted tool categories via ACP callbacks (`enforcer: dolgorae`). Promote when Grok Build CLI enforces and reports per-session containment in ACP. |
| `read_roots` (non-empty) & `non_persistent_history` | `unverified` (`features = false`; `required: true` → `501`) | `grok 2.0.21` lacks native read-only directory mounts and ephemeral/non-persistent session flags. | Hard-denies `FileChangeApproval` writes targeting `read_roots` (`[]` is `dolgorae_enforced([])`); runs normal persistent resumable sessions. Promote when Grok adds native read-only mounts and ephemeral sessions. |
| `config_isolation` (Group 1 & Group 2) | `unverified` (`required: true` → `501`) | Setting `GROK_HOME` does not suppress `~/.grok` hooks or ambient user MCP servers inside `agent stdio`. | Reports Group 1 and Group 2 `isolated: false` + `unverified`. Promote when Grok supports isolated per-session configuration without leaking user hooks or MCPs. |
| Caller `mcp_servers` attach verification | `unverified` when `require_mcp_attach_verification` is omitted, `null`, or `false`; explicit `true` → `501` (`features.caller_mcp_attach_verification = false`) | `session/new` starts MCP servers asynchronously and accepts nonexistent binaries without reporting attach status. | Internal `"dolgorae"` mailbox MCP works by default (with `AQUARIUM_CONTEXT` propagated into `mcpServers[].env`); caller-declared MCPs forward at launch with `require_mcp_attach_verification: false` (`evidence: "unverified"`). Promote to verified when Grok reports synchronous attach status. |
| Native `output_schema` & `workspace_file_deletion` | `prompt_validated` (`native_enforcement: false`); `workspace_file_deletion: false` | ACP v1 lacks a native `outputSchema` parameter and Grok has no dedicated file-delete tool contract. | Prepends role and JSON schema instructions on turn 1 + Core JSON Schema validation (`dolgorae_enforced`). |

**`driver-zcode-app` (`zcode >= 0.18.4`)**

| Function / Constraint | Current Status | Cause | Best-Effort Behavior (`required: false`) & Promotion Condition |
| --- | --- | --- | --- |
| `read_scope` | `unverified` (`required: true` → `501`) | No OS sandbox, and reads outside the workspace never prompt. | Reads follow OS permissions. Promote when ZCode prompts for or blocks outside reads. |
| `write_scope` and non-empty `read_roots` without isolation, with `Bash` or `Agent`, or with a denylist outside strict `0.18.x (>= 0.18.4, < 0.19.0)` | `unverified` (`required: true` → `501`) | A user hook or saved project grant can approve a write without asking the host, an approved shell command can write anywhere, and write prompts from a subagent were not observed. | The driver still denies prompted writes outside the allowed paths. Request `config_isolation` and a tool surface without the shell and subagents to get enforcement. |
| `tool_surface`, `network_access: false`, and `web_search: false` with a denylist, without isolation or outside strict `0.18.x (>= 0.18.4, < 0.19.0)`; `network_access: false` with `Bash` or `Agent` | `unverified` (`required: true` → `501`) | Shell commands have network access, and a denylist covers neither the user's own MCP servers and plugins nor tools added by a later minor/major version (catalog stability across `0.18.x` patches is a bounded residual risk; secondary `toolCount` checks apply only to allowlists and enforced isolated empty-MCP denylists). | Request `config_isolation` on `0.18.x (>= 0.18.4, < 0.19.0)`, or a tool surface without writes, shell, and MCP servers, which gets an exact allowlist. Promote the shell case when ZCode provides a network-restricted shell. |
| Caller `mcp_servers` attach verification | `unverified` when `require_mcp_attach_verification` is omitted, `null`, or `false`; explicit `true` → `501` (`features.caller_mcp_attach_verification = false`) | `session/create` accepts missing binaries, and `mcp/list` opens a separate connection, so nothing reports the session's own attachment before a turn. | The internal `"dolgorae"` mailbox MCP works by default; caller-declared MCPs forward at launch with `require_mcp_attach_verification: false` (`evidence: "unverified"`, switching to `ToolList::Deny` and requiring `[A-Za-z0-9_-]+` names without `__` or leading/trailing `_`). Promote to verified when ZCode reports per-session attach status. |
| `non_persistent_history` | `unverified` (`features = false`; `required: true` → `501`) | `persistence: "deferred"` becomes persistent at the first turn. | Runs a normal persistent session. Promote when ZCode adds such a mode. |
| `config_isolation` Group 2 | `unverified` (does not gate `required: true`) | The private `HOME` drops user-level instructions and skills, but loading of workspace instruction files was not characterized and the protocol does not report it. | Reported as `unverified`. Promote when ZCode reports loaded instruction sources. |
| Resume of an isolated session | unsupported (`session_capabilities().resume = false`) | The session database lives in the private `HOME`, which is removed at close. | Start a new session. |
| Native `output_schema` & `workspace_file_deletion` | `prompt_validated`; `workspace_file_deletion: false` | `session/send` has no schema field, and ZCode has no file-delete tool. | Prompt instructions in every turn + core validation (`dolgorae_enforced`). |
