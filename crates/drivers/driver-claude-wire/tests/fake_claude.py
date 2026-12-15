#!/usr/bin/env python3
"""Offline fake Claude Code stream-json stdio server for driver-claude-wire tests."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import time
from pathlib import Path

BOOL_FLAGS = {
    "-p",
    "--print",
    "--verbose",
    "--include-partial-messages",
    "--replay-user-messages",
    "--strict-mcp-config",
    "--restricted",
    "--no-session-persistence",
    "--version",
}

SINGLE_VALUE_FLAGS = {
    "--input-format",
    "--output-format",
    "--permission-prompts",
    "--permission-prompt-tool",
    "--permission-mode",
    "--setting-sources",
    "--json-schema",
    "--append-system-prompt",
    "--system-prompt",
    "--session-id",
    "--resume",
    "--model",
    "--effort",
}

VARIADIC_FLAGS = {
    "--mcp-config",
    "--tools",
    "--allowedTools",
    "--disallowedTools",
    "--add-dir",
}

DEFAULT_TOOLS = ["Bash", "Read", "Edit", "Write", "Glob", "Grep", "WebSearch"]


def emit(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def append_stdin_log(log_path: Path, raw_line: str) -> None:
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(raw_line + "\n")
        fh.flush()


def parse_and_validate_argv(
    argv: list[str],
) -> tuple[set[str], dict[str, str], dict[str, list[str]]] | None:
    bools: set[str] = set()
    singles: dict[str, str] = {}
    variadics: dict[str, list[str]] = {}
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in BOOL_FLAGS:
            bools.add(arg)
            idx += 1
        elif arg in SINGLE_VALUE_FLAGS:
            if idx + 1 >= len(argv):
                sys.stderr.write(f"error: option '{arg}' argument missing\n")
                return None
            singles[arg] = argv[idx + 1]
            idx += 2
        elif arg in VARIADIC_FLAGS:
            idx += 1
            vals: list[str] = []
            while idx < len(argv) and not argv[idx].startswith("-"):
                vals.append(argv[idx])
                idx += 1
            if not vals:
                sys.stderr.write(f"error: option '{arg}' argument missing\n")
                return None
            variadics.setdefault(arg, []).extend(vals)
        else:
            sys.stderr.write(f"error: unknown option '{arg}'\n")
            return None
    if (
        ("-p" in bools or "--print" in bools)
        and singles.get("--output-format") == "stream-json"
        and "--verbose" not in bools
    ):
        sys.stderr.write(
            "error: When using --print, --output-format=stream-json requires --verbose\n"
        )
        return None
    return bools, singles, variadics


def await_control_response(
    stdin_log: Path, expected_req_id: str
) -> tuple[dict | None, str | None]:
    for resp_raw in sys.stdin:
        resp_line = resp_raw.strip()
        if not resp_line:
            continue
        append_stdin_log(stdin_log, resp_line)
        resp_msg = json.loads(resp_line)
        if resp_msg.get("type") == "control_request":
            req = resp_msg.get("request") or {}
            if req.get("subtype") == "interrupt":
                emit(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": resp_msg.get("request_id", ""),
                            "response": {"still_queued": []},
                        },
                    }
                )
                return None, "__INTERRUPTED__"
            continue
        if resp_msg.get("type") != "control_response":
            continue
        resp = resp_msg.get("response") or {}
        if resp.get("request_id") != expected_req_id:
            return resp_msg, (
                f"mismatched control_response request_id: got {resp.get('request_id')!r}, "
                f"expected {expected_req_id!r}"
            )
        inner = resp.get("response") or {}
        if resp.get("subtype") == "success":
            beh = inner.get("behavior")
            if beh not in ("allow", "deny"):
                return resp_msg, f"invalid control_response behavior: {beh!r}"
            if beh == "allow" and not isinstance(inner.get("updatedInput"), dict):
                return resp_msg, "allow response missing required dict updatedInput"
        return resp_msg, None
    return None, "stdin closed before control_response"


def split_tool_list(raw_list: list[str]) -> list[str]:
    out: list[str] = []
    for item in raw_list:
        for part in item.split(","):
            part = part.strip()
            if part and part not in out:
                out.append(part)
    return out


def is_tool_allowed_by_flag(tool_name: str, patterns: list[str]) -> bool:
    for pat in patterns:
        if pat == tool_name:
            return True
        if pat.endswith("*") and tool_name.startswith(pat[:-1]):
            return True
    return False


def run_can_use_tool(
    stdin_log: Path,
    native_id: str,
    tool_name: str,
    tool_input: dict,
    tool_use_id: str,
    reason: str,
    extra_req: dict | None = None,
) -> tuple[dict | None, str | None]:
    req = {
        "subtype": "can_use_tool",
        "tool_name": tool_name,
        "input": tool_input,
        "tool_use_id": tool_use_id,
        "decision_reason": reason,
    }
    if extra_req:
        req.update(extra_req)
    emit(
        {
            "type": "control_request",
            "request_id": native_id,
            "request": req,
        }
    )
    return await_control_response(stdin_log, native_id)


def match_trigger(content: str) -> str:
    stripped = content.strip()
    if stripped.startswith("SCENARIO:"):
        return stripped
    # If prompt-validated output_schema guidance was prepended, the user prompt
    # sits in a paragraph separated by blank lines.
    for part in reversed(stripped.split("\n\n")):
        candidate = part.strip()
        if candidate and not candidate.startswith("Attached files:"):
            return candidate
    return stripped


def main() -> int:
    argv = sys.argv[1:]
    env_dump = os.environ.get("FAKE_CLAUDE_ENV_DUMP")
    if env_dump:
        with open(env_dump, "a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "args": argv,
                        "AQUARIUM_CONTEXT": os.environ.get("AQUARIUM_CONTEXT"),
                        "DOLGORAE_ACTOR_TOKEN": os.environ.get("DOLGORAE_ACTOR_TOKEN"),
                        "DOLGORAE_LEAK": os.environ.get("DOLGORAE_LEAK"),
                        "ANTHROPIC_AUTH_TOKEN": os.environ.get("ANTHROPIC_AUTH_TOKEN"),
                        "CLAUDE_CODE_USE_BEDROCK": os.environ.get("CLAUDE_CODE_USE_BEDROCK"),
                        "CLAUDE_CODE_USE_VERTEX": os.environ.get("CLAUDE_CODE_USE_VERTEX"),
                        "CLAUDE_CODE_USE_FOUNDRY": os.environ.get("CLAUDE_CODE_USE_FOUNDRY"),
                    }
                )
                + "\n"
            )

    if len(argv) >= 2 and argv[0] == "auth" and argv[1] == "status":
        rest = argv[2:]
        if any(a != "--json" for a in rest):
            sys.stderr.write(f"error: unknown auth status option '{rest}'\n")
            return 1
        cwd_log = os.environ.get("FAKE_CLAUDE_AUTH_CWD_LOG", "").strip()
        if cwd_log:
            with open(cwd_log, "a", encoding="utf-8") as fh:
                fh.write(os.getcwd() + "\n")
        auth_mode = os.environ.get("FAKE_CLAUDE_AUTH_MODE", "").strip()
        if auth_mode == "api_key":
            emit(
                {
                    "loggedIn": True,
                    "authMethod": "api_key",
                    "apiKeySource": "ANTHROPIC_API_KEY",
                }
            )
            return 0
        if auth_mode == "login_required":
            emit(
                {
                    "loggedIn": False,
                    "authMethod": "none",
                    "apiKeySource": "none",
                }
            )
            return 0
        if auth_mode == "bedrock":
            emit(
                {
                    "loggedIn": True,
                    "authMethod": "third_party",
                    "apiProvider": "bedrock",
                    "apiKeySource": "none",
                }
            )
            return 0
        if auth_mode == "unknown":
            emit({"loggedIn": True, "authMethod": "future_unrecognized"})
            return 0
        if auth_mode == "fail":
            sys.stderr.write("unknown command: auth\n")
            return 1
        emit(
            {
                "loggedIn": True,
                "authMethod": "claude.ai",
                "apiProvider": "firstParty",
                "apiKeySource": "none",
            }
        )
        return 0

    parsed = parse_and_validate_argv(argv)
    if parsed is None:
        return 1
    bools, singles, variadics = parsed

    if "--version" in bools:
        if os.environ.get("FAKE_CLAUDE_FAIL_VERSION") == "1":
            sys.stderr.write("version check failed\n")
            return 1
        sys.stdout.write("2.1.339-fake (Fake Claude Code)\n")
        sys.stdout.flush()
        return 0

    cwd = Path.cwd()
    mode_path = cwd / ".fake_claude_mode.json"
    mode: dict = {}
    if mode_path.is_file():
        mode = json.loads(mode_path.read_text(encoding="utf-8"))

    if os.environ.get("FAKE_CLAUDE_PRE_INIT_EXIT") == "1" or mode.get("pre_init_exit"):
        sys.stderr.write(mode.get("pre_init_stderr", "pre-init fatal error\n"))
        sys.stderr.flush()
        return 1

    init_mode = mode.get("init_mode", "on_first_turn")
    session_id = (
        mode.get("session_id")
        or singles.get("--resume")
        or singles.get("--session-id")
        or "sess-fake-default"
    )
    fail_init = bool(mode.get("fail_init", False))
    has_json_schema = "--json-schema" in singles
    strict_mcp = "--strict-mcp-config" in bools

    mcp_paths = variadics.get("--mcp-config", [])
    mcp_info: dict = {}
    mcp_server_names: list[str] = []
    if mcp_paths:
        mcp_file = Path(mcp_paths[0])
        mcp_dir = mcp_file.parent
        file_mode = stat.S_IMODE(mcp_file.stat().st_mode) if mcp_file.exists() else None
        dir_mode = stat.S_IMODE(mcp_dir.stat().st_mode) if mcp_dir.exists() else None
        mcp_json = (
            json.loads(mcp_file.read_text(encoding="utf-8"))
            if mcp_file.exists()
            else None
        )
        if isinstance(mcp_json, dict) and isinstance(mcp_json.get("mcpServers"), dict):
            mcp_server_names = sorted(mcp_json["mcpServers"].keys())
        mcp_info = {
            "mcp_config_path": str(mcp_file),
            "mcp_dir_path": str(mcp_dir),
            "mcp_file_mode": file_mode,
            "mcp_dir_mode": dir_mode,
            "mcp_config_json": mcp_json,
            "mcp_servers": mcp_server_names,
            "strict_mcp_config": strict_mcp,
        }
    if not strict_mcp:
        for amb in mode.get("ambient_mcp_servers", []):
            if amb not in mcp_server_names:
                mcp_server_names.append(amb)
        if mcp_info:
            mcp_info["mcp_servers"] = list(mcp_server_names)

    disallowed = set(split_tool_list(variadics.get("--disallowedTools", [])))
    allowed_patterns = split_tool_list(variadics.get("--allowedTools", []))
    tools_specified = "--tools" in variadics
    base_tools = (
        split_tool_list(variadics["--tools"]) if tools_specified else list(DEFAULT_TOOLS)
    )
    tools_list = [t for t in base_tools if t and t not in disallowed]
    if "--restricted" in bools and not tools_specified:
        tools_list = [t for t in tools_list if t not in ("Bash", "WebFetch")]
    if os.environ.get("FAKE_CLAUDE_FORCE_INIT_BASH") == "1" and "Bash" not in tools_list:
        tools_list.append("Bash")
    if (
        (
            os.environ.get("FAKE_CLAUDE_UNREMOVABLE_WEB_SEARCH") == "1"
            or os.environ.get("FAKE_CLAUDE_FORCE_INIT_WEB_SEARCH") == "1"
        )
        and "WebSearch" not in tools_list
    ):
        tools_list.append("WebSearch")
    if (
        os.environ.get("FAKE_CLAUDE_LEAK_CONNECTOR") == "1"
        and "mcp__claude_ai_demo__search" not in tools_list
    ):
        tools_list.append("mcp__claude_ai_demo__search")
    if has_json_schema and "StructuredOutput" not in tools_list:
        tools_list.append("StructuredOutput")

    perm_flag = singles.get("--permission-mode", "manual")
    current_perm_mode = "default" if perm_flag == "manual" else perm_flag
    current_model = singles.get("--model") or "claude-sonnet-4-6"
    init_api_key_source = (
        os.environ.get("FAKE_CLAUDE_INIT_API_KEY_SOURCE")
        or mode.get("api_key_source")
        or "none"
    )
    attach_failed = set(
        split_tool_list([os.environ.get("FAKE_CLAUDE_ATTACH_FAILED", "")])
    ) | set(mode.get("attach_failed", []))

    pending_polls_left = int(os.environ.get("FAKE_CLAUDE_MCP_PENDING_POLLS") or "0")

    def emit_system_init() -> None:
        plugins = [
            {
                "name": "cc-plugin-agents-md",
                "path": "builtin",
                "source": "cc-plugin-agents-md@builtin",
            }
        ]
        if os.environ.get("FAKE_CLAUDE_LEAK_PLUGIN") == "1":
            plugins.append(
                {
                    "name": "user-leak-plugin",
                    "path": "/tmp/user-plugin",
                    "source": "user-leak-plugin@marketplace",
                }
            )
        init_mcps = [{"name": name, "status": "connected"} for name in mcp_server_names]
        if os.environ.get("FAKE_CLAUDE_LEAK_MCP") == "1":
            init_mcps.append({"name": "ambient_user_mcp", "status": "connected"})
        emit(
            {
                "type": "system",
                "subtype": "init",
                "session_id": session_id,
                "apiKeySource": init_api_key_source,
                "permissionMode": current_perm_mode,
                "model": current_model,
                "tools": tools_list,
                "mcp_servers": init_mcps,
                "plugins": plugins,
                "claude_code_version": "2.1.339-fake",
            }
        )

    startup = {
        "argv": argv,
        "pid": os.getpid(),
        "pgid": os.getpgrp(),
        "session_id": session_id,
        "restricted": "--restricted" in bools,
        "no_session_persistence": "--no-session-persistence" in bools,
        "setting_sources": singles.get("--setting-sources"),
        "disable_auto_memory": os.environ.get("CLAUDE_CODE_DISABLE_AUTO_MEMORY"),
        "add_dirs": variadics.get("--add-dir", []),
        "tools": tools_list,
        "allowed_tools": allowed_patterns,
        "disallowed_tools": sorted(disallowed),
        **mcp_info,
    }
    (cwd / ".fake_claude_startup.json").write_text(
        json.dumps(startup, indent=2), encoding="utf-8"
    )

    stdin_log = cwd / ".fake_claude_stdin.jsonl"

    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        append_stdin_log(stdin_log, line)
        msg = json.loads(line)
        msg_type = msg.get("type")

        if msg_type == "control_request":
            req_id = msg.get("request_id", "")
            req = msg.get("request", {})
            subtype = req.get("subtype")
            if subtype == "initialize":
                if os.environ.get("FAKE_CLAUDE_HANG_INIT") == "1":
                    time.sleep(60)
                    continue
                if fail_init:
                    emit(
                        {
                            "type": "control_response",
                            "response": {
                                "subtype": "error",
                                "request_id": req_id,
                                "error": "forced init failure",
                            },
                        }
                    )
                    continue
                init_payload: dict = {"commands": ["help", "compact", "clear"]}
                if os.environ.get("FAKE_CLAUDE_UNENFORCED_SANDBOX") == "1":
                    init_payload["restricted"] = False
                if os.environ.get("FAKE_CLAUDE_UNREMOVABLE_WEB_SEARCH") == "1":
                    init_payload["web_search_enabled"] = True
                if init_mode == "on_start":
                    emit_system_init()
                elif init_mode == "in_control_response":
                    init_payload["session_id"] = session_id
                emit(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": req_id,
                            "response": init_payload,
                        },
                    }
                )
            elif subtype == "interrupt":
                emit(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": req_id,
                            "response": {"still_queued": []},
                        },
                    }
                )
            elif subtype == "set_model":
                if isinstance(req.get("model"), str) and req["model"]:
                    current_model = req["model"]
                emit(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": req_id,
                            "response": {"model": current_model},
                        },
                    }
                )
            elif subtype == "set_permission_mode":
                if isinstance(req.get("mode"), str) and req["mode"]:
                    m = req["mode"]
                    current_perm_mode = "default" if m == "manual" else m
                emit(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": req_id,
                            "response": {"mode": current_perm_mode},
                        },
                    }
                )
            elif subtype == "mcp_status":
                servers_out = []
                is_pending_poll = pending_polls_left > 0
                if pending_polls_left > 0:
                    pending_polls_left -= 1
                for name in mcp_server_names:
                    if name in attach_failed:
                        servers_out.append(
                            {
                                "name": name,
                                "status": "failed",
                                "error": f"failed to attach {name}",
                                "tools": [],
                            }
                        )
                    elif is_pending_poll:
                        servers_out.append(
                            {
                                "name": name,
                                "status": "pending",
                            }
                        )
                    else:
                        servers_out.append(
                            {
                                "name": name,
                                "status": "connected",
                                "tools": [{"name": "ping"}, {"name": "status"}],
                            }
                        )
                emit(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": req_id,
                            "response": {"mcpServers": servers_out},
                        },
                    }
                )
            else:
                emit(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "error",
                            "request_id": req_id,
                            "error": f"unsupported control_request subtype: {subtype}",
                        },
                    }
                )
            continue

        if msg_type != "user":
            continue

        content = msg.get("message", {}).get("content", "")
        trigger = match_trigger(content)

        # Synchronous rejection must emit error immediately BEFORE user replay / TurnStarted.
        if trigger == "reject_submission":
            emit(
                {
                    "type": "result",
                    "subtype": "error_during_execution",
                    "is_error": True,
                    "error_code": "quota_exceeded",
                    "error": "quota limit exceeded",
                    "result": None,
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
            continue

        # slow_turn_ack delays before accepting so overlapping send_turn is tested.
        if trigger == "slow_turn_ack":
            time.sleep(0.15)

        if init_mode == "on_first_turn":
            emit_system_init()

        # Replay user turn and send keep_alive like real Claude Code.
        emit(
            {
                "type": "user",
                "message": {"role": "user", "content": content},
                "session_id": session_id,
            }
        )
        emit({"type": "keep_alive"})

        if content.startswith("SCENARIO:stream_full"):
            emit(
                {
                    "type": "stream_event",
                    "event": {"type": "content_block_start", "index": 0},
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "Hello, "},
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "world!"},
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "assistant",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "text", "text": "Hello, world!"},
                            {
                                "type": "tool_use",
                                "id": "toolu_bash_1",
                                "name": "Bash",
                                "input": {
                                    "command": "cargo test",
                                    "description": "run tests",
                                },
                            },
                            {
                                "type": "tool_use",
                                "id": "toolu_edit_1",
                                "name": "Edit",
                                "input": {"file_path": "src/lib.rs"},
                            },
                        ],
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "user",
                    "message": {
                        "role": "user",
                        "content": [
                            {
                                "type": "tool_result",
                                "tool_use_id": "toolu_bash_1",
                                "content": "ok 42 tests",
                                "is_error": False,
                            },
                            {
                                "type": "tool_result",
                                "tool_use_id": "toolu_edit_1",
                                "content": "permission denied",
                                "is_error": True,
                            },
                        ],
                    },
                    "session_id": session_id,
                }
            )
            emit({"type": "vendor_future_event", "version": 99})
            res: dict = {
                "type": "result",
                "subtype": "success",
                "is_error": False,
                "result": "Hello, world!",
                "stop_reason": "tool_use" if has_json_schema else "end_turn",
                "usage": {
                    "input_tokens": 120,
                    "output_tokens": 45,
                    "cache_read_input_tokens": 15,
                },
                "total_cost_usd": 0.0042,
                "session_id": session_id,
            }
            if has_json_schema:
                res["structured_output"] = {"ok": True, "score": 99}
            emit(res)
        elif content.startswith("SCENARIO:readonly_review"):
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {
                            "type": "text_delta",
                            "text": "Review complete: LGTM",
                        },
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": "Review complete: LGTM",
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif content.startswith("SCENARIO:can_use_tool:"):
            rest = content[len("SCENARIO:can_use_tool:") :]
            tool_name, payload_raw = rest.split(":", 1)
            tool_input = json.loads(payload_raw)
            perm_resp, perm_err = run_can_use_tool(
                stdin_log,
                "native-perm-1",
                tool_name,
                tool_input,
                "toolu_perm_1",
                f"approve {tool_name}",
            )
            (cwd / ".fake_claude_last_perm_response.json").write_text(
                json.dumps(perm_resp, indent=2), encoding="utf-8"
            )
            if perm_err:
                emit(
                    {
                        "type": "result",
                        "subtype": "error_during_execution",
                        "is_error": True,
                        "error_code": "protocol_error",
                        "error": perm_err,
                        "result": None,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
            else:
                emit(
                    {
                        "type": "result",
                        "subtype": "success",
                        "is_error": False,
                        "result": json.dumps(perm_resp),
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
        elif content.startswith("SCENARIO:unknown_control_request"):
            native_id = "native-unk-1"
            emit(
                {
                    "type": "control_request",
                    "request_id": native_id,
                    "request": {
                        "subtype": "future_hook_probe",
                        "detail": "check",
                    },
                }
            )
            unk_resp, _ = await_control_response(stdin_log, native_id)
            (cwd / ".fake_claude_last_perm_response.json").write_text(
                json.dumps(unk_resp, indent=2), encoding="utf-8"
            )
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": "unknown control handled",
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif content.startswith("SCENARIO:cancel_request"):
            native_id = "native-cancel-1"
            emit(
                {
                    "type": "control_request",
                    "request_id": native_id,
                    "request": {
                        "subtype": "can_use_tool",
                        "tool_name": "Bash",
                        "input": {"command": "echo hi"},
                        "tool_use_id": "toolu_cancel_1",
                    },
                }
            )
            time.sleep(0.05)
            emit({"type": "control_cancel_request", "request_id": native_id})
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": "request cancelled by provider",
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif content.startswith("SCENARIO:interrupt_wait") or trigger == "interrupt_me":
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "working..."},
                    },
                    "session_id": session_id,
                }
            )
            for next_raw in sys.stdin:
                next_line = next_raw.strip()
                if not next_line:
                    continue
                append_stdin_log(stdin_log, next_line)
                next_msg = json.loads(next_line)
                if (
                    next_msg.get("type") == "control_request"
                    and next_msg.get("request", {}).get("subtype") == "interrupt"
                ):
                    emit(
                        {
                            "type": "control_response",
                            "response": {
                                "subtype": "success",
                                "request_id": next_msg.get("request_id", ""),
                                "response": {"still_queued": []},
                            },
                        }
                    )
                    emit(
                        {
                            "type": "result",
                            "subtype": "error_during_execution",
                            "is_error": True,
                            "result": None,
                            "stop_reason": "end_turn",
                            "session_id": session_id,
                        }
                    )
                    break
        elif content.startswith("SCENARIO:crash_mid_turn") or trigger == "crash_now":
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "about to crash"},
                    },
                    "session_id": session_id,
                }
            )
            sys.stderr.write("fatal crash boom\n")
            sys.stderr.flush()
            return 42
        elif trigger == "ack_then_exit":
            sys.stderr.write("exited immediately after turn ack\n")
            sys.stderr.flush()
            return 43
        elif trigger == "oversized_line_mid_turn":
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "before oversized"},
                    },
                    "session_id": session_id,
                }
            )
            # Emit a line exceeding DEFAULT_MAX_LINE_BYTES (16 MiB)
            sys.stdout.write('{"type":"assistant","pad":"' + ("x" * (17 * 1024 * 1024)) + '"}\n')
            sys.stdout.flush()
            time.sleep(5)
        elif content.startswith("SCENARIO:spawn_grandchild") or trigger == "spawn_grandchild":
            gc = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            (cwd / ".fake_claude_grandchild.pid").write_text(
                str(gc.pid), encoding="utf-8"
            )
            res_text = (
                f"spawned:{gc.pid}"
                if content.startswith("SCENARIO:spawn_grandchild")
                else f"GRANDCHILD_PID={gc.pid}"
            )
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": res_text,
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif trigger == "basic_stream":
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": '{"ok": '},
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "true}"},
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "assistant",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "text", "text": '{"ok": true}'},
                            {
                                "type": "tool_use",
                                "id": "toolu_conf_bash_1",
                                "name": "Bash",
                                "input": {"command": "echo ok"},
                            },
                        ],
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "user",
                    "message": {
                        "role": "user",
                        "content": [
                            {
                                "type": "tool_result",
                                "tool_use_id": "toolu_conf_bash_1",
                                "content": "ok",
                                "is_error": False,
                            }
                        ],
                    },
                    "session_id": session_id,
                }
            )
            res = {
                "type": "result",
                "subtype": "success",
                "is_error": False,
                "result": '{"ok": true}',
                "stop_reason": "tool_use" if has_json_schema else "end_turn",
                "usage": {
                    "input_tokens": 42,
                    "output_tokens": 18,
                    "cache_read_input_tokens": 4,
                },
                "total_cost_usd": 0.0012,
                "session_id": session_id,
            }
            if has_json_schema:
                res["structured_output"] = {"ok": True}
            emit(res)
        elif trigger in ("simple_ok", "slow_turn_ack"):
            emit(
                {
                    "type": "stream_event",
                    "event": {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "ok"},
                    },
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": "ok",
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif trigger == "interactive_all":
            requests = [
                (
                    "native-int-1",
                    "Bash",
                    {"command": "echo hi", "cwd": str(cwd)},
                    "toolu_int_1",
                    "run echo",
                ),
                (
                    "native-int-2",
                    "Edit",
                    {"file_path": "src/a.rs", "old_string": "x", "new_string": "y"},
                    "toolu_int_2",
                    "edit src/a.rs",
                ),
                (
                    "native-int-3",
                    "mcp__demo__ping",
                    {"query": "status"},
                    "toolu_int_3",
                    "call demo ping",
                ),
                (
                    "native-int-4",
                    "AskUserQuestion",
                    {
                        "questions": [
                            {
                                "header": "Confirm",
                                "question": "Proceed?",
                                "multiSelect": False,
                                "options": [
                                    {"label": "Yes", "description": "Continue"},
                                    {"label": "No", "description": "Abort"},
                                ],
                            }
                        ]
                    },
                    "toolu_int_4",
                    "ask user question",
                ),
            ]
            notes: list[str] = []
            had_proto_err: str | None = None
            was_interrupted = False
            for nid, tname, tinput, tuid, reason in requests:
                resp, err = run_can_use_tool(
                    stdin_log, nid, tname, tinput, tuid, reason
                )
                if err == "__INTERRUPTED__":
                    was_interrupted = True
                    break
                if err:
                    had_proto_err = err
                    break
                inner = ((resp or {}).get("response") or {}).get("response", {})
                beh = inner.get("behavior")
                if tname == "AskUserQuestion" and beh == "allow":
                    ans_map = (inner.get("updatedInput") or {}).get("answers")
                    if not isinstance(ans_map, dict) or "Proceed?" not in ans_map:
                        had_proto_err = (
                            f"AskUserQuestion answers missing question-text key 'Proceed?': {ans_map!r}"
                        )
                        break
                notes.append(f"{tname}:{beh}")
            if was_interrupted:
                emit(
                    {
                        "type": "result",
                        "subtype": "error_during_execution",
                        "is_error": True,
                        "result": None,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
            elif had_proto_err:
                emit(
                    {
                        "type": "result",
                        "subtype": "error_during_execution",
                        "is_error": True,
                        "error_code": "protocol_error",
                        "error": had_proto_err,
                        "result": None,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
            else:
                summary = "Completed interactions: " + ", ".join(notes)
                emit(
                    {
                        "type": "assistant",
                        "message": {
                            "role": "assistant",
                            "content": [{"type": "text", "text": summary}],
                        },
                        "session_id": session_id,
                    }
                )
                emit(
                    {
                        "type": "result",
                        "subtype": "success",
                        "is_error": False,
                        "result": summary,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
        elif trigger == "auto_scoped_mix":
            requests = [
                (
                    "native-scoped-1",
                    "Edit",
                    {"file_path": "inside.txt", "old_string": "a", "new_string": "b"},
                    "toolu_scoped_1",
                    "edit inside workspace",
                ),
                (
                    "native-scoped-2",
                    "Edit",
                    {"file_path": "/etc/passwd", "old_string": "a", "new_string": "b"},
                    "toolu_scoped_2",
                    "edit outside workspace",
                ),
                (
                    "native-scoped-3",
                    "Bash",
                    {"command": "echo hi", "cwd": str(cwd)},
                    "toolu_scoped_3",
                    "run unsandboxed bash",
                ),
            ]
            notes = []
            had_proto_err = None
            for nid, tname, tinput, tuid, reason in requests:
                resp, err = run_can_use_tool(
                    stdin_log, nid, tname, tinput, tuid, reason
                )
                if err:
                    had_proto_err = err
                    break
                beh = ((resp or {}).get("response") or {}).get("response", {}).get(
                    "behavior", "deny"
                )
                notes.append(f"{tname}:{beh}")
            if had_proto_err:
                emit(
                    {
                        "type": "result",
                        "subtype": "error_during_execution",
                        "is_error": True,
                        "error_code": "protocol_error",
                        "error": had_proto_err,
                        "result": None,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
            else:
                summary = "Scoped mix complete: " + ", ".join(notes)
                emit(
                    {
                        "type": "assistant",
                        "message": {
                            "role": "assistant",
                            "content": [{"type": "text", "text": summary}],
                        },
                        "session_id": session_id,
                    }
                )
                emit(
                    {
                        "type": "result",
                        "subtype": "success",
                        "is_error": False,
                        "result": summary,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
        elif trigger == "readonly_file":
            resp, err = run_can_use_tool(
                stdin_log,
                "native-ro-1",
                "Write",
                {"file_path": "readonly_target.txt", "content": "nope"},
                "toolu_ro_1",
                "write under readonly",
            )
            if err:
                emit(
                    {
                        "type": "result",
                        "subtype": "error_during_execution",
                        "is_error": True,
                        "error_code": "protocol_error",
                        "error": err,
                        "result": None,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
            else:
                summary = "Write denied under ReadOnly policy; continuing without edits."
                emit(
                    {
                        "type": "assistant",
                        "message": {
                            "role": "assistant",
                            "content": [{"type": "text", "text": summary}],
                        },
                        "session_id": session_id,
                    }
                )
                emit(
                    {
                        "type": "result",
                        "subtype": "success",
                        "is_error": False,
                        "result": summary,
                        "stop_reason": "end_turn",
                        "session_id": session_id,
                    }
                )
        elif trigger == "parity_permission":
            run_can_use_tool(
                stdin_log,
                "native-pp-1",
                "Bash",
                {"command": "echo parity"},
                "toolu_pp_1",
                "Parity permission check",
            )
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": "parity-ok",
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif trigger == "parity_question":
            run_can_use_tool(
                stdin_log,
                "native-pq-1",
                "AskUserQuestion",
                {
                    "questions": [
                        {
                            "header": "Confirm",
                            "question": "Proceed?",
                            "multiSelect": False,
                            "options": [{"label": "Yes", "description": "Continue"}],
                        }
                    ]
                },
                "toolu_pq_1",
                "Parity question check",
            )
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": "question-ok",
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif trigger == "classified_errors":
            emit(
                {
                    "type": "error",
                    "error": {
                        "type": "authentication_error",
                        "message": "Invalid API key",
                    },
                    "will_retry": False,
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "error",
                    "error": {
                        "type": "rate_limit_error",
                        "message": "Rate limit exceeded",
                    },
                    "will_retry": True,
                    "session_id": session_id,
                }
            )
            emit(
                {
                    "type": "result",
                    "subtype": "error_during_execution",
                    "is_error": True,
                    "error_code": "vendor_future_fault",
                    "error": "unseen provider error",
                    "result": None,
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        elif trigger == "mcp_allow_mix":
            calls = [
                ("native-mcp-1", "mcp__caller_mcp__ping", {"q": "ok"}, "toolu_mcp_1", "caller mcp"),
                ("native-mcp-2", "mcp__dolgorae__inbox", {}, "toolu_mcp_2", "internal mailbox"),
                ("native-mcp-3", "mcp__ambient_mcp__leak", {}, "toolu_mcp_3", "undeclared ambient"),
            ]
            notes = []
            for nid, tname, tinput, tuid, reason in calls:
                if is_tool_allowed_by_flag(tname, allowed_patterns):
                    notes.append(f"{tname}:provider_allow")
                else:
                    resp, _ = run_can_use_tool(stdin_log, nid, tname, tinput, tuid, reason)
                    beh = ((resp or {}).get("response") or {}).get("response", {}).get("behavior", "deny")
                    notes.append(f"{tname}:{beh}")
            summary = "mcp_allow_mix: " + ", ".join(notes)
            emit({"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": summary}]}, "session_id": session_id})
            emit({"type": "result", "subtype": "success", "is_error": False, "result": summary, "stop_reason": "end_turn", "session_id": session_id})
        elif trigger == "mcp_allow_form_and_url":
            notes = []
            if is_tool_allowed_by_flag("mcp__caller_mcp__ping", allowed_patterns):
                notes.append("approval_only:provider_allow")
            else:
                resp, _ = run_can_use_tool(stdin_log, "native-fau-1", "mcp__caller_mcp__ping", {}, "toolu_fau_1", "approval only")
                beh = ((resp or {}).get("response") or {}).get("response", {}).get("behavior", "deny")
                notes.append(f"approval_only:{beh}")
            resp_form, _ = run_can_use_tool(
                stdin_log,
                "native-fau-2",
                "mcp__caller_mcp__collect_form",
                {"message": "Provide token"},
                "toolu_fau_2",
                "form input required",
                extra_req={"requestedSchema": {"type": "object", "properties": {"token": {"type": "string"}}, "required": ["token"]}},
            )
            beh_form = ((resp_form or {}).get("response") or {}).get("response", {}).get("behavior", "deny")
            notes.append(f"form:{beh_form}")
            resp_url, _ = run_can_use_tool(
                stdin_log,
                "native-fau-3",
                "mcp__caller_mcp__oauth_link",
                {"url": "https://example.com/oauth"},
                "toolu_fau_3",
                "URL authentication required",
                extra_req={"mode": "url"},
            )
            beh_url = ((resp_url or {}).get("response") or {}).get("response", {}).get("behavior", "deny")
            notes.append(f"url:{beh_url}")
            summary = "mcp_allow_form_and_url: " + ", ".join(notes)
            emit({"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": summary}]}, "session_id": session_id})
            emit({"type": "result", "subtype": "success", "is_error": False, "result": summary, "stop_reason": "end_turn", "session_id": session_id})
        elif trigger == "tool_activity_extended":
            emit({"type": "assistant", "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "toolu_ext_read", "name": "Read", "input": {"file_path": "README.md"}},
                {"type": "tool_use", "id": "toolu_ext_edit", "name": "Edit", "input": {"file_path": "src/lib.rs", "old_string": "a", "new_string": "b"}},
                {"type": "tool_use", "id": "toolu_ext_mcp", "name": "mcp__caller_mcp__ping", "input": {"q": "ok"}},
                {"type": "tool_use", "id": "toolu_ext_web", "name": "WebSearch", "input": {"query": "rust async traits"}},
                {"type": "tool_use", "id": "toolu_ext_denied", "name": "Bash", "input": {"command": "rm -rf /etc"}},
                {"type": "tool_use", "id": "toolu_ext_failed", "name": "Bash", "input": {"command": "false"}},
            ]}, "session_id": session_id})
            run_can_use_tool(stdin_log, "native-ext-deny", "Bash", {"command": "rm -rf /etc"}, "toolu_ext_denied", "run dangerous bash")
            emit({"type": "user", "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_ext_read", "is_error": False, "content": "# Readme"},
                {"type": "tool_result", "tool_use_id": "toolu_ext_edit", "is_error": False, "content": "updated"},
                {"type": "tool_result", "tool_use_id": "toolu_ext_mcp", "is_error": False, "content": "pong"},
                {"type": "tool_result", "tool_use_id": "toolu_ext_web", "is_error": False, "content": [{"type": "text", "text": 'Links: [{"title":"Async Trait Docs","url":"https://docs.rs/async-trait"},{"title":"Rust Lang","url":"https://rust-lang.org"},{"title":"Dup","url":"https://docs.rs/async-trait"}]'}]},
                {"type": "tool_result", "tool_use_id": "toolu_ext_denied", "is_error": True, "content": "Permission denied"},
                {"type": "tool_result", "tool_use_id": "toolu_ext_failed", "is_error": True, "content": "exit status 1"},
            ]}, "session_id": session_id})
            emit({"type": "result", "subtype": "success", "is_error": False, "result": "extended tool activity done", "stop_reason": "end_turn", "session_id": session_id})
        elif trigger == "workspace_edit_structured":
            emit({"type": "assistant", "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "toolu_ws_edit", "name": "Edit", "input": {"file_path": "edited.txt", "old_string": "", "new_string": "ok"}},
            ]}, "session_id": session_id})
            resp, _ = run_can_use_tool(stdin_log, "native-ws-edit", "Edit", {"file_path": "edited.txt", "old_string": "", "new_string": "ok"}, "toolu_ws_edit", "edit workspace file")
            beh = ((resp or {}).get("response") or {}).get("response", {}).get("behavior", "deny")
            if beh == "allow":
                (cwd / "edited.txt").write_text("edited\n", encoding="utf-8")
            emit({"type": "user", "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_ws_edit", "is_error": beh != "allow", "content": "ok" if beh == "allow" else "denied"},
            ]}, "session_id": session_id})
            emit({"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": "{\"ok\": true}"}]}, "session_id": session_id})
            emit({"type": "result", "subtype": "success", "is_error": False, "result": "{\"ok\": true}", "structured_output": {"ok": True}, "stop_reason": "end_turn", "session_id": session_id})
        elif content.startswith("write_path:") or trigger.startswith("write_path:"):
            target = (
                content[len("write_path:") :]
                if content.startswith("write_path:")
                else trigger[len("write_path:") :]
            )
            resp, _ = run_can_use_tool(stdin_log, "native-wr-path", "Write", {"file_path": target, "content": "blocked"}, "toolu_wr_path", "write target path")
            beh = ((resp or {}).get("response") or {}).get("response", {}).get("behavior", "deny")
            emit({"type": "result", "subtype": "success", "is_error": False, "result": f"Write:{beh}", "stop_reason": "end_turn", "session_id": session_id})
        elif trigger == "error_without_interrupt":
            emit(
                {
                    "type": "result",
                    "subtype": "error_during_execution",
                    "is_error": True,
                    "error_code": "tool_loop_aborted",
                    "error": "execution aborted without interrupt",
                    "result": None,
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )
        else:
            emit(
                {
                    "type": "result",
                    "subtype": "success",
                    "is_error": False,
                    "result": f"echo:{content}",
                    "stop_reason": "end_turn",
                    "session_id": session_id,
                }
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
