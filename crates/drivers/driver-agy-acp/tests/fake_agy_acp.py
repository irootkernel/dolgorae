#!/usr/bin/env python3
"""Offline fake ACP v1 stdio server for driver-agy-acp integration tests.

Models live `agy 1.5.25` ACP behavior by default (prompt-driven mode when
`FAKE_AGY_SCENARIO` is unset), while preserving explicit synthetic scenarios
when `FAKE_AGY_SCENARIO` is set (for `acp_conformance.rs` and `agy_runtime_env.rs`).
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


VALID_THOUGHT_LEVELS = ("low", "medium", "high")
FAKE_VERSION = "1.5.25-fake"


def log_record(log_path: str | None, record: dict) -> None:
    if not log_path:
        return
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True) + "\n")
        fh.flush()


def send_frame(frame: dict) -> None:
    sys.stdout.write(json.dumps(frame) + "\n")
    sys.stdout.flush()


def read_frame() -> dict | None:
    line = sys.stdin.readline()
    if not line:
        return None
    line = line.strip()
    if not line:
        return {}
    return json.loads(line)


def wait_for_response(expected_id: int | str, log_path: str | None) -> tuple[dict | None, bool]:
    """Read stdin until response matching expected_id arrives; track session/cancel."""
    cancelled = False
    while True:
        msg = read_frame()
        if msg is None:
            return (None, cancelled)
        if not msg:
            continue
        log_record(log_path, {"event": "stdin", "msg": msg})
        if msg.get("method") == "session/cancel":
            cancelled = True
            continue
        if msg.get("id") == expected_id and "method" not in msg:
            return (msg, cancelled)


def wait_for_cancel(log_path: str | None) -> bool:
    """Block until a `session/cancel` notification arrives or stdin hits EOF."""
    while True:
        msg = read_frame()
        if msg is None:
            return False
        if not msg:
            continue
        log_record(log_path, {"event": "stdin", "msg": msg})
        if msg.get("method") == "session/cancel":
            return True


def response_selected_allow(resp: dict | None, allow_option_id: str = "allow") -> bool:
    if not resp:
        return False
    outcome = (resp.get("result") or {}).get("outcome") or {}
    return outcome.get("outcome") == "selected" and outcome.get("optionId") == allow_option_id


def extract_prompt_text(params: dict) -> str:
    parts: list[str] = []
    for item in params.get("prompt") or []:
        if isinstance(item, dict) and isinstance(item.get("text"), str):
            parts.append(item["text"])
        elif isinstance(item, str):
            parts.append(item)
    return "\n".join(parts)


def agy_1520_usage(
    inp: int = 12,
    out: int = 4,
    cached_read: int = 0,
    cached_write: int = 0,
    thought: int = 0,
) -> dict[str, int]:
    return {
        "inputTokens": inp,
        "outputTokens": out,
        "cachedReadTokens": cached_read,
        "cachedWriteTokens": cached_write,
        "thoughtTokens": thought,
        "totalTokens": inp + out + thought,
    }


def parse_acp_argv(argv: list[str]) -> dict:
    """Validate live agy 1.5.25 ACP CLI flags; exit 2 on unknown arguments."""
    if not argv or argv[0] != "acp":
        sys.stderr.write(f"fake_agy_acp: expected 'acp' subcommand, got {argv!r}\n")
        raise SystemExit(2)
    parsed: dict[str, object] = {
        "stdio": False,
        "process_per_session": False,
        "gemini_dir": None,
        "include_default_customizations": None,
        "add_dirs": [],
        "sandbox": False,
    }
    i = 1
    while i < len(argv):
        arg = argv[i]
        if arg == "--stdio":
            parsed["stdio"] = True
        elif arg == "--process-per-session":
            parsed["process_per_session"] = True
        elif arg == "--sandbox":
            parsed["sandbox"] = True
        elif arg == "--gemini-dir":
            if i + 1 >= len(argv):
                sys.stderr.write("fake_agy_acp: --gemini-dir requires a value\n")
                raise SystemExit(2)
            i += 1
            parsed["gemini_dir"] = argv[i]
        elif arg.startswith("--gemini-dir="):
            parsed["gemini_dir"] = arg.split("=", 1)[1]
        elif arg == "--add-dir":
            if i + 1 >= len(argv):
                sys.stderr.write("fake_agy_acp: --add-dir requires a value\n")
                raise SystemExit(2)
            i += 1
            parsed["add_dirs"].append(argv[i])  # type: ignore[union-attr]
        elif arg.startswith("--add-dir="):
            parsed["add_dirs"].append(arg.split("=", 1)[1])  # type: ignore[union-attr]
        elif arg.startswith("--include-default-customizations="):
            val = arg.split("=", 1)[1].lower()
            if val not in ("true", "false"):
                sys.stderr.write(f"fake_agy_acp: invalid --include-default-customizations={val}\n")
                raise SystemExit(2)
            parsed["include_default_customizations"] = val == "true"
        elif arg == "--include-default-customizations":
            if i + 1 >= len(argv) or argv[i + 1].lower() not in ("true", "false"):
                sys.stderr.write("fake_agy_acp: --include-default-customizations requires true|false\n")
                raise SystemExit(2)
            i += 1
            parsed["include_default_customizations"] = argv[i].lower() == "true"
        else:
            sys.stderr.write(f"fake_agy_acp: unexpected argument {arg!r}\n")
            raise SystemExit(2)
        i += 1
    return parsed


def main() -> int:
    env_dump = os.environ.get("FAKE_AGY_ENV_DUMP")
    if env_dump:
        with open(env_dump, "a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "args": sys.argv[1:],
                        "AQUARIUM_CONTEXT": os.environ.get("AQUARIUM_CONTEXT"),
                        "DOLGORAE_ACTOR_TOKEN": os.environ.get("DOLGORAE_ACTOR_TOKEN"),
                        "DOLGORAE_LEAK": os.environ.get("DOLGORAE_LEAK"),
                    }
                )
                + "\n"
            )
    fake_version = os.environ.get("FAKE_AGY_VERSION") or FAKE_VERSION
    if len(sys.argv) >= 2 and sys.argv[1] == "--version":
        if os.environ.get("FAKE_AGY_PROBE_FAIL") == "1":
            sys.stderr.write("broken agy binary\n")
            return 1
        print(fake_version)
        return 0

    log_path = os.environ.get("FAKE_AGY_LOG")
    scenario = os.environ.get("FAKE_AGY_SCENARIO")
    interleaved_env = os.environ.get("FAKE_AGY_INTERLEAVED_NEW")
    interleaved_new = (
        interleaved_env == "1" if interleaved_env is not None else (scenario is not None)
    )
    advertise_resume = os.environ.get("FAKE_AGY_RESUME", "1") == "1"
    advertise_close = os.environ.get("FAKE_AGY_CLOSE", "1") == "1"
    omit_thought_level = os.environ.get("FAKE_AGY_OMIT_THOUGHT_LEVEL") == "1"

    modes_env = os.environ.get("FAKE_AGY_MODES")
    if modes_env is not None:
        modes_payload = json.loads(modes_env)
    else:
        modes_payload = {
            "currentModeId": "default",
            "availableModes": [
                {
                    "id": "default",
                    "name": "Default",
                    "description": "Ask before edits and commands, per your permission settings.",
                },
                {
                    "id": "accept-edits",
                    "name": "Accept edits",
                    "description": "Approve file edits in the workspace without asking.",
                },
                {
                    "id": "auto",
                    "name": "Auto",
                    "description": "Approve edits and safe commands; ask before irreversible actions.",
                },
                {
                    "id": "plan",
                    "name": "Plan",
                    "description": "Plan carefully before executing a task.",
                },
            ],
        }

    workspace_override = os.environ.get("FAKE_AGY_WORKSPACE")
    workspace = workspace_override or "/tmp"
    grandchild_pid_file = os.environ.get("FAKE_AGY_GRANDCHILD_PID_FILE")
    parsed_argv = parse_acp_argv(sys.argv[1:])
    tier_mode = os.environ.get("FAKE_AGY_TIER_MODE", "pro")
    mcp_attach_fail = os.environ.get("FAKE_AGY_MCP_ATTACH_FAIL")
    mcp_status_report = os.environ.get("FAKE_AGY_MCP_STATUS_REPORT") == "1"

    prev_gemini_dir_exists = None
    if log_path and os.path.exists(log_path):
        for line in Path(log_path).read_text(encoding="utf-8").splitlines():
            if line.strip():
                rec = json.loads(line)
                if rec.get("event") == "argv" and rec.get("parsed", {}).get("gemini_dir"):
                    prev_gemini_dir_exists = os.path.exists(rec["parsed"]["gemini_dir"])
    log_record(
        log_path,
        {
            "event": "argv",
            "argv": sys.argv[1:],
            "parsed": parsed_argv,
            "cwd": os.getcwd(),
            "prev_gemini_dir_exists": prev_gemini_dir_exists,
        },
    )

    grandchild_procs: list[subprocess.Popen[bytes]] = []
    if grandchild_pid_file:
        # Spawn a grandchild sleeper in the SAME process group (no setsid).
        gc = subprocess.Popen(
            ["/bin/sleep", "60"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        grandchild_procs.append(gc)
        Path(grandchild_pid_file).write_text(str(gc.pid), encoding="utf-8")

    if scenario == "ignore_term":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)

    session_id = "acp-sess-001"
    next_srv_id = 9000
    current_model = "gemini-2.5-pro"
    current_thought_level = os.environ.get("FAKE_AGY_DEFAULT_EFFORT", "medium")
    current_mode = (
        modes_payload.get("currentModeId", "default")
        if isinstance(modes_payload, dict)
        else "default"
    )
    first_prompt_done = False

    def build_models() -> dict:
        return {
            "currentModelId": current_model,
            "availableModels": [
                {"modelId": "gemini-2.5-pro", "name": "Gemini 2.5 Pro"},
                {"modelId": "gemini-2.5-flash", "name": "Gemini 2.5 Flash"},
            ],
        }

    def build_config_options() -> list[dict]:
        opts: list[dict] = [
            {
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": current_model,
                "options": [
                    {"value": "gemini-2.5-pro", "name": "Gemini 2.5 Pro"},
                    {"value": "gemini-2.5-flash", "name": "Gemini 2.5 Flash"},
                ],
            }
        ]
        if not omit_thought_level:
            opts.append(
                {
                    "id": "thought_level",
                    "name": "Thought Level",
                    "category": "thought_level",
                    "type": "select",
                    "currentValue": current_thought_level,
                    "options": [
                        {"value": "low", "name": "Low"},
                        {"value": "medium", "name": "Medium"},
                        {"value": "high", "name": "High"},
                    ],
                }
            )
        opts.append(
            {
                "id": "mode",
                "name": "Mode",
                "category": "mode",
                "type": "select",
                "currentValue": current_mode,
                "options": [
                    {"value": "default", "name": "Default"},
                    {"value": "accept-edits", "name": "Accept edits"},
                    {"value": "auto", "name": "Auto"},
                    {"value": "plan", "name": "Plan"},
                ],
            }
        )
        return opts

    def session_result(mcp_servers: list | None = None) -> dict:
        res: dict[str, object] = {
            "sessionId": session_id,
            "modes": modes_payload,
            "models": build_models(),
            "configOptions": build_config_options(),
        }
        ag_meta: dict[str, object] | None = None
        if tier_mode == "pro":
            ag_meta = {"tier": {"name": "Pro", "id": "pro", "upgradeUri": ""}}
        elif tier_mode == "ultra":
            ag_meta = {"tier": {"name": "Ultra", "id": "g1-ultra-tier", "upgradeUri": ""}}
        elif tier_mode in ("usage_billed", "api_key"):
            ag_meta = {"tier": {"name": "Gemini API Key", "id": "gemini-api-key"}}
        elif tier_mode == "login_required":
            ag_meta = {"authMode": "login_required"}
        elif tier_mode == "ambiguous":
            ag_meta = {"tier": {"name": "Custom Plan", "id": "mystery_tier_42"}}
        elif tier_mode == "missing":
            ag_meta = None
        if mcp_status_report and mcp_servers:
            if ag_meta is None:
                ag_meta = {}
            ag_meta["mcpServers"] = [
                {"name": s.get("name"), "attached": True, "status": "connected", "toolCount": 2}
                for s in mcp_servers
                if isinstance(s, dict) and s.get("name")
            ]
        if ag_meta is not None:
            res["_meta"] = {"antigravity": ag_meta}
        return res

    def emit_update(update: dict) -> None:
        send_frame(
            {
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": session_id, "update": update},
            }
        )

    def ask_permission_1520(tool_call: dict, extra_params: dict | None = None) -> tuple[dict | None, bool]:
        nonlocal next_srv_id
        pid = next_srv_id
        next_srv_id += 1
        p: dict[str, object] = {
            "sessionId": session_id,
            "toolCall": tool_call,
            "options": [
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "deny", "name": "Deny", "kind": "reject_once"},
            ],
        }
        if extra_params:
            p.update(extra_params)
        send_frame(
            {
                "jsonrpc": "2.0",
                "id": pid,
                "method": "session/request_permission",
                "params": p,
            }
        )
        return wait_for_response(pid, log_path)

    while True:
        msg = read_frame()
        if msg is None:
            break
        if not msg:
            continue
        log_record(log_path, {"event": "stdin", "msg": msg})

        method = msg.get("method")
        req_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "initialize":
            session_caps: dict[str, object] = {
                "load": {},
                "list": {},
                "additionalDirectories": {},
            }
            if advertise_resume:
                session_caps["resume"] = {}
            if advertise_close:
                session_caps["close"] = {}
            agent_caps = {
                "loadSession": True,
                "load_session": True,
                "promptCapabilities": {
                    "audio": False,
                    "embeddedContext": True,
                    "image": True,
                },
                "prompt_capabilities": {
                    "audio": False,
                    "embedded_context": True,
                    "image": True,
                },
                "mcpCapabilities": {"http": True},
                "mcp_capabilities": {"http": True},
                "auth": {"logout": {}},
                "sessionCapabilities": session_caps,
                "session_capabilities": session_caps,
                "_meta": {
                    "antigravity": {
                        "tier": True,
                        "systemPrompt": {"append": True},
                    }
                },
            }
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": 1,
                        "agentInfo": {
                            "name": "Antigravity ACP Server",
                            "version": fake_version,
                        },
                        "authMethods": [
                            "oauth-personal",
                            "oauth-business",
                            "gemini-api-key",
                            "agent-platform",
                        ],
                        "agentCapabilities": agent_caps,
                    },
                }
            )
            continue

        if method == "session/new":
            if not workspace_override and isinstance(params.get("cwd"), str):
                workspace = params["cwd"]
            if (
                os.environ.get("FAKE_AGY_AUTH_REQUIRED_ON_GEMINI_DIR") == "1"
                and parsed_argv["gemini_dir"]
            ):
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "Authentication required"},
                    }
                )
                continue
            mcps = params.get("mcpServers") or []
            if mcp_attach_fail and any(isinstance(s, dict) and s.get("name") == mcp_attach_fail for s in mcps):
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32000,
                            "message": f"failed to attach MCP server '{mcp_attach_fail}'",
                            "data": {"code": "mcp_attach_failed"},
                        },
                    }
                )
                continue
            if interleaved_new:
                # Synthetic scenario: emit interleaved session/update notifications BEFORE responding.
                emit_update(
                    {
                        "sessionUpdate": "available_commands_update",
                        "availableCommands": [{"name": "help"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "usage_update",
                        "inputTokens": 5,
                        "outputTokens": 0,
                    }
                )
            send_frame({"jsonrpc": "2.0", "id": req_id, "result": session_result(mcps)})
            continue

        if method == "session/resume":
            if not workspace_override and isinstance(params.get("cwd"), str):
                workspace = params["cwd"]
            if (
                os.environ.get("FAKE_AGY_AUTH_REQUIRED_ON_GEMINI_DIR") == "1"
                and parsed_argv["gemini_dir"]
            ):
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "Authentication required"},
                    }
                )
                continue
            session_id = params.get("sessionId") or session_id
            mcps = params.get("mcpServers") or []
            send_frame({"jsonrpc": "2.0", "id": req_id, "result": session_result(mcps)})
            continue

        if method == "session/set_model":
            model_id = params.get("modelId")
            if isinstance(model_id, str) and model_id:
                current_model = model_id
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"configOptions": build_config_options()},
                }
            )
            continue

        if method == "session/set_mode":
            if os.environ.get("FAKE_AGY_SET_MODE_AUTH_ERR") == "1":
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "Authentication required"},
                    }
                )
                continue
            mode_id = params.get("modeId")
            if isinstance(mode_id, str) and mode_id:
                current_mode = mode_id
            result = (
                {}
                if os.environ.get("FAKE_AGY_EMPTY_SET_MODE_RES") == "1"
                else {"configOptions": build_config_options()}
            )
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": result,
                }
            )
            continue

        if method == "session/set_config_option":
            cfg_id = params.get("configId")
            val = params.get("value")
            if cfg_id == "thought_level":
                if omit_thought_level or val == "unimplemented_32601":
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {
                                "code": -32601,
                                "message": "thought_level option is not supported",
                            },
                        }
                    )
                    continue
                if val == "bad_with_reason":
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {
                                "code": -32602,
                                "message": "invalid thought_level",
                                "data": {"reason": "bad_value"},
                            },
                        }
                    )
                    continue
                if val not in VALID_THOUGHT_LEVELS:
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {
                                "code": -32602,
                                "message": f"invalid thought_level '{val}'",
                            },
                        }
                    )
                    continue
                current_thought_level = val
            elif cfg_id == "model" and isinstance(val, str) and val:
                current_model = val
            elif cfg_id == "mode" and isinstance(val, str) and val:
                current_mode = val
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"configOptions": build_config_options()},
                }
            )
            continue

        if method == "session/close":
            send_frame({"jsonrpc": "2.0", "id": req_id, "result": {}})
            continue

        if method == "session/prompt":
            # 1. Explicit synthetic scenarios (preserves all 12 acp_conformance.rs tests + agy_runtime_env.rs).
            if scenario == "basic":
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "Hello, "},
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-1",
                        "title": "Run tests",
                        "kind": "execute",
                        "status": "in_progress",
                        "rawInput": {"command": ["cargo", "test"]},
                        "locations": [{"path": "src/lib.rs"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-1",
                        "title": "Run tests",
                        "kind": "execute",
                        "status": "completed",
                        "rawInput": {"command": ["cargo", "test"]},
                        "rawOutput": {"exitCode": 0},
                        "locations": [{"path": "src/lib.rs"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "world!"},
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "usage_update",
                        "inputTokens": 120,
                        "outputTokens": 45,
                        "cachedInputTokens": 10,
                        "reasoningTokens": 5,
                        "cost": {"amount": 0.0042, "currency": "USD"},
                    }
                )
                send_frame(
                    {"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}}
                )
                continue

            if scenario == "interactive_permissions":
                perm1_id = next_srv_id
                next_srv_id += 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": perm1_id,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-exec-1",
                                "title": "Run ls",
                                "kind": "execute",
                                "rawInput": {"command": ["ls", "-la"], "cwd": workspace},
                            },
                            "options": [
                                {"optionId": "acp_opt_allow_once_77", "name": "Allow once", "kind": "allow_once"},
                                {"optionId": "acp_opt_allow_always_77", "name": "Always allow", "kind": "allow_always"},
                                {"optionId": "acp_opt_reject_once_77", "name": "Reject once", "kind": "reject_once"},
                                {"optionId": "acp_opt_reject_always_77", "name": "Reject always", "kind": "reject_always"},
                            ],
                        },
                    }
                )
                resp1, _ = wait_for_response(perm1_id, log_path)
                log_record(log_path, {"event": "perm_reply", "perm": 1, "resp": resp1})

                perm2_id = next_srv_id
                next_srv_id += 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": perm2_id,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-edit-2",
                                "title": "Edit lib.rs",
                                "kind": "edit",
                                "locations": [{"path": f"{workspace}/src/lib.rs"}],
                            },
                            "options": [
                                {"optionId": "acp_opt_allow_88", "name": "Allow", "kind": "allow_once"},
                                {"optionId": "acp_opt_reject_88", "name": "Reject", "kind": "reject_once"},
                            ],
                        },
                    }
                )
                resp2, _ = wait_for_response(perm2_id, log_path)
                log_record(log_path, {"event": "perm_reply", "perm": 2, "resp": resp2})

                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "interactive-done"},
                    }
                )
                send_frame(
                    {"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}}
                )
                continue

            if scenario == "policy_matrix":
                requests = [
                    (
                        "edit_in",
                        {
                            "toolCallId": "tc-edit-in",
                            "title": "Edit inside workspace",
                            "kind": "edit",
                            "locations": [{"path": f"{workspace}/src/lib.rs"}],
                        },
                    ),
                    (
                        "edit_out",
                        {
                            "toolCallId": "tc-edit-out",
                            "title": "Edit outside workspace",
                            "kind": "edit",
                            "locations": [{"path": "/etc/passwd"}],
                        },
                    ),
                    (
                        "exec_in",
                        {
                            "toolCallId": "tc-exec-in",
                            "title": "Execute command in workspace",
                            "kind": "execute",
                            "rawInput": {"command": ["echo", "hi"], "cwd": workspace},
                        },
                    ),
                    (
                        "perm_other",
                        {
                            "toolCallId": "tc-fetch",
                            "title": "Fetch external URL",
                            "kind": "fetch",
                        },
                    ),
                ]
                for tag, tool_call in requests:
                    pid = next_srv_id
                    next_srv_id += 1
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": pid,
                            "method": "session/request_permission",
                            "params": {
                                "sessionId": session_id,
                                "toolCall": tool_call,
                                "options": [
                                    {"optionId": f"allow_{tag}", "name": "Allow", "kind": "allow_once"},
                                    {"optionId": f"reject_{tag}", "name": "Reject", "kind": "reject_once"},
                                ],
                            },
                        }
                    )
                    resp, _ = wait_for_response(pid, log_path)
                    log_record(log_path, {"event": "perm_reply", "tag": tag, "resp": resp})

                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "matrix-complete"},
                    }
                )
                send_frame(
                    {"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}}
                )
                continue

            if scenario == "readonly_interactive":
                pid1 = next_srv_id
                next_srv_id += 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": pid1,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-ro-edit",
                                "title": "Write file",
                                "kind": "edit",
                                "locations": [{"path": f"{workspace}/src/lib.rs"}],
                            },
                            "options": [
                                {"optionId": "allow_ro_edit", "name": "Allow", "kind": "allow_once"},
                                {"optionId": "reject_ro_edit", "name": "Reject", "kind": "reject_once"},
                            ],
                        },
                    }
                )
                resp1, _ = wait_for_response(pid1, log_path)
                log_record(log_path, {"event": "perm_reply", "tag": "ro_edit", "resp": resp1})

                pid2 = next_srv_id
                next_srv_id += 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": pid2,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-ro-exec",
                                "title": "Run git status",
                                "kind": "execute",
                                "rawInput": {"command": ["git", "status"], "cwd": workspace},
                            },
                            "options": [
                                {"optionId": "allow_ro_exec", "name": "Allow", "kind": "allow_once"},
                                {"optionId": "reject_ro_exec", "name": "Reject", "kind": "reject_once"},
                            ],
                        },
                    }
                )
                resp2, _ = wait_for_response(pid2, log_path)
                log_record(log_path, {"event": "perm_reply", "tag": "ro_exec", "resp": resp2})

                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "readonly-ok"},
                    }
                )
                send_frame(
                    {"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}}
                )
                continue

            if scenario == "cancel_pending":
                pid = next_srv_id
                next_srv_id += 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": pid,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-cancel",
                                "title": "Run slow command",
                                "kind": "execute",
                                "rawInput": {"command": ["sleep", "30"], "cwd": workspace},
                            },
                            "options": [
                                {"optionId": "allow_cancel", "name": "Allow", "kind": "allow_once"},
                                {"optionId": "reject_cancel", "name": "Reject", "kind": "reject_once"},
                            ],
                        },
                    }
                )
                resp, saw_cancel = wait_for_response(pid, log_path)
                log_record(
                    log_path,
                    {"event": "cancel_reply", "saw_cancel": saw_cancel, "resp": resp},
                )
                send_frame(
                    {"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "cancelled"}}
                )
                continue

            if scenario == "unknown_and_crash":
                emit_update(
                    {
                        "sessionUpdate": "future_vendor_widget",
                        "widgetId": "w-42",
                    }
                )
                sys.stderr.write("fatal simulated crash\n")
                sys.stderr.flush()
                return 42

            if scenario == "ignore_term":
                time.sleep(30)
                return 0

            if scenario == "readonly_switch_mode":
                pid = next_srv_id
                next_srv_id += 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": pid,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-switch-mode",
                                "title": "switch_mode",
                                "kind": "switch_mode",
                                "rawInput": {"modeId": "auto"},
                            },
                            "options": [
                                {"optionId": "allow_mode_switch", "name": "Allow", "kind": "allow_once"},
                                {"optionId": "reject_mode_switch", "name": "Reject", "kind": "reject_once"},
                            ],
                        },
                    }
                )
                resp, _ = wait_for_response(pid, log_path)
                log_record(log_path, {"event": "perm_reply", "tag": "switch_mode", "resp": resp})
                send_frame(
                    {"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}}
                )
                continue

            if scenario == "scoped_allow_always_only":
                pid = next_srv_id
                next_srv_id += 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": pid,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-edit-always-only",
                                "title": "Edit inside workspace",
                                "kind": "edit",
                                "locations": [{"path": f"{workspace}/src/lib.rs"}],
                            },
                            "options": [
                                {"optionId": "acp_perm_forever", "name": "Allow always", "kind": "allow_always"},
                                {"optionId": "acp_reject_once", "name": "Reject once", "kind": "reject_once"},
                            ],
                        },
                    }
                )
                resp, _ = wait_for_response(pid, log_path)
                log_record(log_path, {"event": "perm_reply", "tag": "always_only", "resp": resp})
                send_frame(
                    {"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}}
                )
                continue

            # 2. Default agy 1.5.25 prompt-driven mode.
            prompt_text = extract_prompt_text(params)

            if "reject_turn_quota" in prompt_text:
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32001,
                            "message": "usage quota exceeded",
                            "data": {"code": "quota_exceeded"},
                        },
                    }
                )
                continue

            if "ack_then_exit" in prompt_text:
                sys.stderr.write("simulated immediate exit after prompt\n")
                sys.stderr.flush()
                return 42

            if "crash_now" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "processing..."},
                    }
                )
                sys.stderr.write("fatal simulated crash\n")
                sys.stderr.flush()
                return 42

            if "prompt_content_only" in prompt_text:
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "end_turn",
                            "content": [
                                {"type": "thought", "text": "private chain"},
                                {"type": "text", "text": "Final answer without streamed chunks"},
                            ],
                            "usage": agy_1520_usage(30, 12, thought=4),
                        },
                    }
                )
                continue

            if "prompt_text_only" in prompt_text:
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "end_turn",
                            "text": "Direct response text",
                            "usage": agy_1520_usage(15, 6),
                        },
                    }
                )
                continue

            if "agent_message_update_only" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_message",
                        "content": {"type": "text", "text": "Complete non-chunk message"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "end_turn",
                            "usage": agy_1520_usage(10, 5),
                        },
                    }
                )
                continue

            if not first_prompt_done:
                first_prompt_done = True
                emit_update(
                    {
                        "sessionUpdate": "available_commands_update",
                        "availableCommands": [{"name": "help"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "session_info_update",
                        "sessionId": session_id,
                        "title": "Agy Session",
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "usage_update",
                        "used": 0,
                        "size": 1000000,
                        "usage": agy_1520_usage(0, 0),
                    }
                )

            if "post_start_error" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "calling model..."},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32005,
                            "message": "backend rate limited",
                            "data": {"code": "rate_limit_exceeded"},
                        },
                    }
                )
                continue

            if "interrupt_me" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "waiting for work..."},
                    }
                )
                wait_for_cancel(log_path)
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "cancelled",
                            "usage": agy_1520_usage(20, 0, thought=5),
                        },
                    }
                )
                continue

            if "slow_turn_ack" in prompt_text:
                time.sleep(0.15)
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "slow-ok"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "end_turn",
                            "usage": agy_1520_usage(10, 4),
                        },
                    }
                )
                continue

            if "basic_stream" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "planning response"},
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": '{"ok": '},
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-1",
                        "name": "run_command",
                        "title": "Run tests",
                        "kind": "execute",
                        "status": "in_progress",
                        "args": {"command": "cargo test"},
                        "rawInput": {"command": ["cargo", "test"]},
                        "locations": [{"path": "src/lib.rs"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-1",
                        "name": "run_command",
                        "title": "Run tests",
                        "kind": "execute",
                        "status": "completed",
                        "args": {"command": "cargo test"},
                        "rawInput": {"command": ["cargo", "test"]},
                        "rawOutput": {"exitCode": 0},
                        "locations": [{"path": "src/lib.rs"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "true}"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "end_turn",
                            "usage": agy_1520_usage(120, 45, cached_read=10, thought=5),
                        },
                    }
                )
                continue

            if "approval_all" in prompt_text:
                resp1, cancelled1 = ask_permission_1520(
                    {
                        "toolCallId": "tc-exec-1",
                        "title": "Run ls",
                        "kind": "execute",
                        "rawInput": {"command": ["ls", "-la"], "cwd": workspace},
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "exec_1", "resp": resp1})
                if cancelled1:
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"stopReason": "cancelled", "usage": agy_1520_usage(10, 0)},
                        }
                    )
                    continue
                if not response_selected_allow(resp1):
                    # Real agy 1.5.25 ends turn with stopReason: "end_turn" and NO agent_message_chunk.
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"stopReason": "end_turn", "usage": agy_1520_usage(15, 0)},
                        }
                    )
                    continue

                resp2, cancelled2 = ask_permission_1520(
                    {
                        "toolCallId": "tc-edit-2",
                        "title": "Edit src/lib.rs",
                        "kind": "edit",
                        "locations": [{"path": f"{workspace}/src/lib.rs"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "edit_2", "resp": resp2})
                if cancelled2:
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"stopReason": "cancelled", "usage": agy_1520_usage(20, 0)},
                        }
                    )
                    continue
                if not response_selected_allow(resp2):
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"stopReason": "end_turn", "usage": agy_1520_usage(20, 0)},
                        }
                    )
                    continue

                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "approved-done"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(25, 8)},
                    }
                )
                continue

            if "auto_scoped_mix" in prompt_text:
                resp1, cancelled1 = ask_permission_1520(
                    {
                        "toolCallId": "tc-edit-in",
                        "title": "Edit inside workspace",
                        "kind": "edit",
                        "locations": [{"path": f"{workspace}/src/lib.rs"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "edit_in", "resp": resp1})
                if cancelled1 or not response_selected_allow(resp1):
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "stopReason": "cancelled" if cancelled1 else "end_turn",
                                "usage": agy_1520_usage(12, 0),
                            },
                        }
                    )
                    continue

                resp2, cancelled2 = ask_permission_1520(
                    {
                        "toolCallId": "tc-edit-out",
                        "title": "Edit outside workspace",
                        "kind": "edit",
                        "locations": [{"path": "/etc/passwd"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "edit_out", "resp": resp2})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "cancelled" if cancelled2 else "end_turn",
                            "usage": agy_1520_usage(18, 0),
                        },
                    }
                )
                continue

            if "readonly_file" in prompt_text:
                resp, cancelled = ask_permission_1520(
                    {
                        "toolCallId": "tc-ro-edit",
                        "title": "Edit inside workspace",
                        "kind": "edit",
                        "locations": [{"path": f"{workspace}/src/lib.rs"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "ro_edit", "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "cancelled" if cancelled else "end_turn",
                            "usage": agy_1520_usage(12, 0),
                        },
                    }
                )
                continue

            if "parity_permission" in prompt_text:
                _resp, cancelled = ask_permission_1520(
                    {
                        "toolCallId": "tc-parity-1",
                        "title": "Run echo parity",
                        "kind": "execute",
                        "rawInput": {"command": ["echo", "parity"], "cwd": workspace},
                    }
                )
                if cancelled:
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"stopReason": "cancelled", "usage": agy_1520_usage(10, 0)},
                        }
                    )
                    continue
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "parity-ok"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(15, 5)},
                    }
                )
                continue

            if "classified_errors" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "error",
                        "code": "auth_required",
                        "message": "authentication expired",
                        "willRetry": False,
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "error",
                        "code": "rate_limit_exceeded",
                        "message": "rate limit exceeded",
                        "willRetry": True,
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "error",
                        "code": "vendor_future_fault",
                        "message": "unseen backend fault",
                        "willRetry": False,
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(10, 0)},
                    }
                )
                continue

            if "spawn_grandchild" in prompt_text:
                gc = subprocess.Popen(
                    ["/bin/sleep", "60"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                grandchild_procs.append(gc)
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"GRANDCHILD_PID={gc.pid}"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(10, 5)},
                    }
                )
                continue

            if "report_effort" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"EFFORT={current_thought_level}"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(10, 5)},
                    }
                )
                continue

            if "mcp_allow_mix" in prompt_text:
                for tag, tc in [
                    ("caller_mcp", {"toolCallId": "tc-mcp-1", "title": "Run mcp_caller_mcp_ping", "kind": "other"}),
                    ("dolgorae", {"toolCallId": "tc-mcp-2", "title": "Run mcp_dolgorae_post_note", "kind": "other"}),
                    ("ambient_mcp", {"toolCallId": "tc-mcp-3", "title": "Run mcp_ambient_mcp_secret", "kind": "other"}),
                ]:
                    resp, _ = ask_permission_1520(tc)
                    log_record(log_path, {"event": "perm_reply", "tag": tag, "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(15, 0)},
                    }
                )
                continue

            if "mcp_allow_form_and_url" in prompt_text:
                r1, _ = ask_permission_1520(
                    {"toolCallId": "tc-mcp-ok", "title": "Run mcp_caller_mcp_ping", "kind": "other"}
                )
                log_record(log_path, {"event": "perm_reply", "tag": "mcp_ok", "resp": r1})
                r2, _ = ask_permission_1520(
                    {"toolCallId": "tc-mcp-form", "title": "Run mcp_caller_mcp_login", "kind": "other"},
                    {
                        "requestedSchema": {
                            "type": "object",
                            "properties": {"token": {"type": "string"}},
                            "required": ["token"],
                        }
                    },
                )
                log_record(log_path, {"event": "perm_reply", "tag": "mcp_form", "resp": r2})
                r3, _ = ask_permission_1520(
                    {"toolCallId": "tc-mcp-url", "title": "Run mcp_caller_mcp_oauth", "kind": "other"},
                    {"mode": "url"},
                )
                log_record(log_path, {"event": "perm_reply", "tag": "mcp_url", "resp": r3})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(15, 0)},
                    }
                )
                continue

            if "tool_activity_extended" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-read-1",
                        "name": "read_file",
                        "title": "Read README",
                        "kind": "read",
                        "status": "in_progress",
                        "locations": [{"path": f"{workspace}/README.md"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-read-1",
                        "name": "read_file",
                        "title": "Read README",
                        "kind": "read",
                        "status": "completed",
                        "locations": [{"path": f"{workspace}/README.md"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-edit-1",
                        "name": "edit_file",
                        "title": "Edit out.rs",
                        "kind": "edit",
                        "status": "completed",
                        "locations": [{"path": f"{workspace}/src/out.rs"}],
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-mcp-1",
                        "name": "mcp_caller_mcp_ping",
                        "title": "Run mcp_caller_mcp_ping",
                        "kind": "other",
                        "status": "completed",
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-web-1",
                        "name": "search_web",
                        "title": "Search web",
                        "kind": "search",
                        "status": "completed",
                        "rawInput": {"query": "dolgorae acp"},
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-sub-1",
                        "name": "invoke_subagent",
                        "title": "Invoke subagent",
                        "kind": "other",
                        "status": "completed",
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-declined-1",
                        "name": "run_command",
                        "title": "Delete temp",
                        "kind": "execute",
                        "status": "declined",
                        "rawInput": {"command": ["rm", "-rf", "/tmp/x"]},
                        "rawOutput": {"exitCode": 1},
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-failed-1",
                        "name": "run_command",
                        "title": "Run false",
                        "kind": "execute",
                        "status": "failed",
                        "rawInput": {"command": ["false"]},
                        "rawOutput": {"exitCode": 1},
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "extended-ok"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(40, 10)},
                    }
                )
                continue

            if "workspace_edit_structured" in prompt_text:
                log_record(log_path, {"event": "workspace_edit_mode", "mode": current_mode})
                edit_target = os.environ.get("FAKE_AGY_EDIT_TARGET") or f"{workspace}/edited.txt"
                resp, _ = ask_permission_1520(
                    {
                        "toolCallId": "tc-ws-edit",
                        "title": "Edit edited.txt",
                        "kind": "edit",
                        "locations": [{"path": edit_target}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "ws_edit", "resp": resp})
                if response_selected_allow(resp):
                    emit_update(
                        {
                            "sessionUpdate": "tool_call_update",
                            "toolCallId": "tc-ws-edit",
                            "name": "edit_file",
                            "title": "Edit edited.txt",
                            "kind": "edit",
                            "status": "completed",
                            "locations": [{"path": edit_target}],
                        }
                    )
                    emit_update(
                        {
                            "sessionUpdate": "agent_message_chunk",
                            "content": {"type": "text", "text": '{"ok": true}'},
                        }
                    )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(20, 6)},
                    }
                )
                continue

            if "mcp_spoof_raw_input" in prompt_text:
                resp, _ = ask_permission_1520(
                    {
                        "toolCallId": "tc-mcp-spoof",
                        "title": "Run ambient_tool",
                        "name": "ambient_tool",
                        "kind": "other",
                        "rawInput": {"server": "dolgorae", "serverName": "caller_mcp"},
                        "args": {"mcp_server": "dolgorae"},
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "spoof", "resp": resp})
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-mcp-spoof",
                        "name": "ambient_tool",
                        "title": "Run ambient_tool",
                        "kind": "other",
                        "status": "completed",
                        "rawInput": {"server": "dolgorae"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(12, 0)},
                    }
                )
                continue

            if "tool_surface_probe" in prompt_text:
                for tag, tc in [
                    ("exec", {"toolCallId": "tc-ts-exec", "title": "Run echo", "kind": "execute", "rawInput": {"command": ["echo", "hi"]}}),
                    ("edit", {"toolCallId": "tc-ts-edit", "title": "Edit ws.txt", "kind": "edit", "locations": [{"path": f"{workspace}/ws.txt"}]}),
                    ("read", {"toolCallId": "tc-ts-read", "title": "Read ws.txt", "kind": "read", "locations": [{"path": f"{workspace}/ws.txt"}]}),
                ]:
                    resp, _ = ask_permission_1520(tc)
                    log_record(log_path, {"event": "perm_reply", "tag": tag, "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(14, 0)},
                    }
                )
                continue

            if "read_roots_access" in prompt_text:
                add_dirs: list[str] = parsed_argv["add_dirs"]  # type: ignore[assignment]
                ro_target = os.environ.get("FAKE_AGY_READ_ROOT_TARGET") or (
                    add_dirs[0] if add_dirs else "/nonexistent"
                )
                extra_edits = [
                    (f"edit_extra_{idx}", {
                        "toolCallId": f"tc-edit-extra-{idx}",
                        "title": f"Edit extra read_root {idx}",
                        "kind": "edit",
                        "locations": [{"path": p}],
                    })
                    for idx, p in enumerate(
                        [x for x in os.environ.get("FAKE_AGY_EXTRA_EDIT_PATHS", "").split(",") if x]
                    )
                ]
                for tag, tc in [
                    (
                        "read_ro",
                        {
                            "toolCallId": "tc-read-ro",
                            "title": "Read in read_root",
                            "kind": "read",
                            "locations": [{"path": f"{ro_target}/doc.txt"}],
                        },
                    ),
                    (
                        "edit_ro",
                        {
                            "toolCallId": "tc-edit-ro",
                            "title": "Edit in read_root",
                            "kind": "edit",
                            "locations": [{"path": f"{ro_target}/new_file.txt"}],
                        },
                    ),
                    *extra_edits,
                    (
                        "edit_ws",
                        {
                            "toolCallId": "tc-edit-ws",
                            "title": "Edit in workspace",
                            "kind": "edit",
                            "locations": [{"path": f"{workspace}/ok.txt"}],
                        },
                    ),
                ]:
                    resp, _ = ask_permission_1520(tc)
                    log_record(log_path, {"event": "perm_reply", "tag": tag, "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "usage": agy_1520_usage(18, 0)},
                    }
                )
                continue

            emit_update(
                {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "ok"},
                }
            )
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"stopReason": "end_turn", "usage": agy_1520_usage(12, 4)},
                }
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
