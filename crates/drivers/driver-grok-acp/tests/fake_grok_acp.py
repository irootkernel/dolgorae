#!/usr/bin/env python3
"""Offline deterministic fake `grok 2.0.21` ACP v1 server for `driver-grok-acp` tests.

Strictly validates CLI invocation shapes matching unified Grok Build CLI v2.0:
  - `--version`
  - `whoami --format json`
  - `about --json`
  - `--mcp-stub` (harmless MCP command placeholder for conformance tests)
  - `--permission-mode default agent --no-leader stdio`
Any unexpected argv exits 2 so invalid CLI wiring fails loudly.
"""

from __future__ import annotations

import json
import os
import select
import signal
import subprocess
import sys
import time
from typing import Any


def send_frame(obj: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def log_record(path: str | None, record: dict[str, Any]) -> None:
    if not path:
        return
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, separators=(",", ":")) + "\n")


def read_frame(log_path: str | None) -> dict[str, Any] | None:
    line = sys.stdin.readline()
    if not line:
        return None
    line = line.strip()
    if not line:
        return {}
    msg = json.loads(line)
    log_record(log_path, {"event": "stdin", "msg": msg})
    return msg


def grok_usage(
    inp: int, out: int, *, cached: int = 0, reasoning: int = 0
) -> dict[str, Any]:
    return {
        "usage": {
            "inputTokens": inp,
            "outputTokens": out,
            "totalTokens": inp + out,
            "cachedReadTokens": cached,
            "reasoningTokens": reasoning,
        }
    }


def extract_prompt_text(params: dict[str, Any]) -> str:
    prompt = params.get("prompt")
    if isinstance(prompt, str):
        return prompt
    if isinstance(prompt, list):
        parts: list[str] = []
        for item in prompt:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict) and isinstance(item.get("text"), str):
                parts.append(item["text"])
        return "\n".join(parts)
    return ""


def response_selected_allow(resp: dict[str, Any]) -> bool:
    outcome = resp.get("result", {}).get("outcome", {})
    if not isinstance(outcome, dict) or outcome.get("outcome") != "selected":
        return False
    opt_id = str(outcome.get("optionId", ""))
    return "allow" in opt_id


def wait_for_cancel(log_path: str | None, timeout_sec: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        remaining = max(0.05, deadline - time.monotonic())
        ready, _, _ = select.select([sys.stdin], [], [], min(0.2, remaining))
        if not ready:
            continue
        msg = read_frame(log_path)
        if msg is None:
            return False
        if msg.get("method") == "session/cancel":
            return True
    return False


def spawn_sleeper(pid_file: str | None = None) -> int:
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if pid_file:
        with open(pid_file, "w", encoding="utf-8") as fh:
            fh.write(f"{proc.pid}\n")
    return proc.pid


def handle_cli_subcommand(argv: list[str], version: str) -> int | None:
    if argv == ["--version"]:
        print(f"grok {version} (000000000000, public 1.0.112) [unified]")
        return 0
    if argv == ["--mcp-stub"]:
        return 0

    auth_mode = os.environ.get("FAKE_GROK_AUTH_MODE", "subscription")
    if argv == ["whoami", "--format", "json"]:
        if auth_mode == "usage_billed":
            print(
                json.dumps(
                    {
                        "isAuthenticated": True,
                        "hasAccessToken": True,
                        "authMode": "api_key",
                    }
                )
            )
        elif auth_mode == "login_required":
            print(json.dumps({"isAuthenticated": False, "hasAccessToken": False}))
        elif auth_mode == "unknown":
            print(json.dumps({}))
        else:
            print(
                json.dumps(
                    {
                        "isAuthenticated": True,
                        "hasAccessToken": True,
                        "email": "fake@example.com",
                    }
                )
            )
        return 0

    if argv == ["about", "--json"]:
        if auth_mode == "usage_billed":
            print(
                json.dumps(
                    {
                        "cliVersion": version,
                        "subscriptionTier": "usage_billed",
                    }
                )
            )
        elif auth_mode == "login_required":
            print(json.dumps({"cliVersion": version, "subscriptionTier": None}))
        elif auth_mode == "unknown":
            print(json.dumps({"cliVersion": version}))
        else:
            print(json.dumps({"cliVersion": version, "subscriptionTier": "Super"}))
        return 0

    return None


def main() -> int:
    argv = sys.argv[1:]
    version = os.environ.get("FAKE_GROK_VERSION", "2.0.21-fake")
    log_path = os.environ.get("FAKE_GROK_LOG")
    env_dump = os.environ.get("FAKE_GROK_ENV_DUMP")
    if env_dump:
        with open(env_dump, "a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "args": argv,
                        "AQUARIUM_CONTEXT": os.environ.get("AQUARIUM_CONTEXT"),
                        "DOLGORAE_ACTOR_TOKEN": os.environ.get("DOLGORAE_ACTOR_TOKEN"),
                        "DOLGORAE_LEAK": os.environ.get("DOLGORAE_LEAK"),
                    }
                )
                + "\n"
            )

    rc = handle_cli_subcommand(argv, version)
    if rc is not None:
        return rc

    expected_argv = ["--permission-mode", "default", "agent", "--no-leader", "stdio"]
    if argv != expected_argv:
        sys.stderr.write(
            f"fake_grok_acp.py: unexpected argv {argv!r}; expected {expected_argv!r}\n"
        )
        return 2

    log_record(log_path, {"event": "argv", "argv": argv, "cwd": os.getcwd()})

    scenario = os.environ.get("FAKE_GROK_SCENARIO", "basic")
    allow_resume = os.environ.get("FAKE_GROK_RESUME", "1") != "0"
    allow_close = os.environ.get("FAKE_GROK_CLOSE", "1") != "0"
    omit_effort = os.environ.get("FAKE_GROK_OMIT_EFFORT", "0") == "1"
    effort_unimplemented = os.environ.get("FAKE_GROK_EFFORT_UNIMPLEMENTED", "0") == "1"
    omit_modes = os.environ.get("FAKE_GROK_OMIT_MODES", "0") == "1"
    strip_term_meta = os.environ.get("FAKE_GROK_STRIP_TERMINAL_TOOL_META", "0") == "1"
    resume_held_remaining = int(os.environ.get("FAKE_GROK_RESUME_HELD_COUNT", "0"))
    mcp_attach_fail = os.environ.get("FAKE_GROK_MCP_ATTACH_FAIL", "")
    auth_fail_session = os.environ.get("FAKE_GROK_AUTH_FAIL_SESSION", "0") == "1"

    if scenario == "ignore_term":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        spawn_sleeper(os.environ.get("FAKE_GROK_GRANDCHILD_PID_FILE"))

    session_id = "grok-sess-1"
    workspace = os.getcwd()
    current_mode = "default"
    current_model = "grok-4.7"
    current_effort = "medium"
    next_server_req_id = 100
    first_prompt_done = False

    def emit_update(update: dict[str, Any]) -> None:
        send_frame(
            {
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": session_id, "update": update},
            }
        )

    def emit_xai_noise() -> None:
        send_frame(
            {
                "jsonrpc": "2.0",
                "method": "_x.ai/turn_metrics",
                "params": {"sessionId": session_id, "latencyMs": 12},
            }
        )

    def build_config_options() -> list[dict[str, Any]]:
        opts: list[dict[str, Any]] = [
            {
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": current_model,
                "options": [
                    {"value": "grok-4.7", "name": "Grok 4.7"},
                    {"value": "grok-4.20-reasoning", "name": "Grok 4.20 Reasoning"},
                ],
            }
        ]
        if not omit_effort:
            opts.append(
                {
                    "id": "reasoning_effort",
                    "name": "Reasoning Effort",
                    "category": "thought_level",
                    "type": "select",
                    "currentValue": current_effort,
                    "options": [
                        {"value": "low", "name": "Low"},
                        {"value": "medium", "name": "Medium"},
                        {"value": "high", "name": "High"},
                        {"value": "xhigh", "name": "XHigh"},
                    ],
                }
            )
        return opts

    def ask_permission(
        tool_call: dict[str, Any], extra_params: dict[str, Any] | None = None
    ) -> tuple[dict[str, Any], bool]:
        nonlocal next_server_req_id
        srv_id = next_server_req_id
        next_server_req_id += 1
        params: dict[str, Any] = {
            "sessionId": session_id,
            "toolCall": tool_call,
            "options": [
                {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
                {"optionId": "allow-always", "name": "Allow always", "kind": "allow_always"},
                {"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"},
                {"optionId": "reject-always", "name": "Reject always", "kind": "reject_always"},
            ],
        }
        if extra_params:
            params.update(extra_params)
        send_frame(
            {
                "jsonrpc": "2.0",
                "id": srv_id,
                "method": "session/request_permission",
                "params": params,
            }
        )
        cancelled = False
        while True:
            msg = read_frame(log_path)
            if msg is None:
                return {}, True
            if msg.get("method") == "session/cancel":
                cancelled = True
                continue
            if msg.get("id") == srv_id:
                return msg, cancelled

    while True:
        msg = read_frame(log_path)
        if msg is None:
            break
        if not msg:
            continue
        method = msg.get("method")
        req_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "initialize":
            sess_caps: dict[str, Any] = {"list": {}}
            if allow_resume:
                sess_caps["resume"] = {}
            if allow_close:
                sess_caps["close"] = {}
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": 1,
                        "agentCapabilities": {
                            "loadSession": False,
                            "promptCapabilities": {
                                "embeddedContext": True,
                                "image": False,
                                "audio": False,
                            },
                            "mcpCapabilities": {"http": True, "sse": True},
                            "sessionCapabilities": sess_caps,
                        },
                        "agentInfo": {
                            "name": "grok",
                            "title": "Grok Build CLI",
                            "version": version,
                        },
                        "_meta": {"agentVersion": version},
                    },
                }
            )
            continue

        if method in ("session/new", "session/resume"):
            if method == "session/resume" and resume_held_remaining > 0:
                resume_held_remaining -= 1
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32600,
                            "message": "Invalid request",
                            "data": {
                                "code": "held_by_other_process",
                                "heldBy": "quitting_grok",
                            },
                        },
                    }
                )
                continue
            if auth_fail_session:
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "Authentication required"},
                    }
                )
                continue
            mcp_servers = params.get("mcpServers") or []
            if mcp_attach_fail and any(
                isinstance(s, dict) and s.get("name") == mcp_attach_fail
                for s in mcp_servers
            ):
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32000,
                            "message": f"failed to attach mcp server '{mcp_attach_fail}'",
                        },
                    }
                )
                continue
            if isinstance(params.get("cwd"), str) and params["cwd"]:
                workspace = params["cwd"]
            if method == "session/resume" and isinstance(params.get("sessionId"), str):
                session_id = params["sessionId"]
            else:
                session_id = "grok-sess-1"
            res_payload: dict[str, Any] = {
                "sessionId": session_id,
                "models": {
                    "currentModelId": current_model,
                    "availableModels": [
                        {"modelId": "grok-4.7", "name": "Grok 4.7"},
                        {
                            "modelId": "grok-4.20-reasoning",
                            "name": "Grok 4.20 Reasoning",
                        },
                    ],
                },
                "configOptions": build_config_options(),
                "_meta": {"currentWorkingDirectory": workspace},
            }
            if not omit_modes:
                res_payload["modes"] = {
                    "currentModeId": current_mode,
                    "availableModes": [
                        {"id": "default", "name": "Default"},
                        {"id": "plan", "name": "Plan"},
                        {"id": "ask", "name": "Ask"},
                    ],
                }
            send_frame({"jsonrpc": "2.0", "id": req_id, "result": res_payload})
            continue

        if method == "session/set_mode":
            current_mode = str(params.get("modeId") or current_mode)
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"currentModeId": current_mode},
                }
            )
            continue

        if method == "session/set_model":
            current_model = str(params.get("modelId") or current_model)
            send_frame(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"_meta": {"modelState": {"currentModelId": current_model}}},
                }
            )
            continue

        if method == "session/set_config_option":
            cid = params.get("configId")
            val = params.get("value")
            if effort_unimplemented:
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32601,
                            "message": f"method session/set_config_option unimplemented ({cid!r}={val!r})",
                        },
                    }
                )
                continue
            if cid != "reasoning_effort" or omit_effort or val not in (
                "low",
                "medium",
                "high",
                "xhigh",
            ):
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32602,
                            "message": f"invalid config option {cid!r}={val!r}",
                        },
                    }
                )
                continue
            current_effort = str(val)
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
            return 0

        if method == "session/cancel":
            continue

        if method == "session/prompt":
            prompt_text = extract_prompt_text(params)

            if scenario == "ignore_term":
                emit_update(
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "sleeping under ignore_term"},
                    }
                )
                while True:
                    time.sleep(1.0)

            if scenario == "unknown_and_crash":
                emit_update({"sessionUpdate": "vendor_future_event", "value": 1})
                time.sleep(0.05)
                return 42

            if "reject_turn_quota" in prompt_text:
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32002,
                            "message": "quota exceeded",
                            "data": {"errorCode": "quota_exceeded"},
                        },
                    }
                )
                continue

            if "ack_then_exit" in prompt_text:
                time.sleep(0.12)
                return 7

            if "crash_now" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "partial before crash"},
                    }
                )
                time.sleep(0.05)
                return 42

            if "prompt_content_only" in prompt_text:
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "end_turn",
                            "content": [
                                {"type": "text", "text": "Final answer without streamed chunks"}
                            ],
                            "_meta": grok_usage(12, 6),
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
                            "_meta": grok_usage(10, 4),
                        },
                    }
                )
                continue

            if "agent_message_update_only" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_message",
                        "content": {"type": "text", "text": "Update message only"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(10, 5)},
                    }
                )
                continue

            if not first_prompt_done:
                first_prompt_done = True
                emit_xai_noise()
                emit_update(
                    {
                        "sessionUpdate": "available_commands_update",
                        "availableCommands": [{"name": "help"}],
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

            if "report_effort" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"EFFORT={current_effort}"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(10, 4)},
                    }
                )
                continue

            if "switch_mode_probe" in prompt_text:
                resp, _ = ask_permission(
                    {
                        "toolCallId": "tc-switch-mode",
                        "title": "switch_mode to default",
                        "kind": "switch_mode",
                        "name": "switch_mode",
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "switch_mode", "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(10, 0)},
                    }
                )
                continue

            if "tool_surface_probe" in prompt_text:
                for tag, tc in [
                    (
                        "exec",
                        {
                            "toolCallId": "tc-ts-exec",
                            "title": "Run echo",
                            "kind": "execute",
                            "rawInput": {"command": ["echo", "hi"]},
                        },
                    ),
                    (
                        "edit",
                        {
                            "toolCallId": "tc-ts-edit",
                            "title": "Edit ws.txt",
                            "kind": "edit",
                            "locations": [{"path": f"{workspace}/ws.txt"}],
                        },
                    ),
                    (
                        "read",
                        {
                            "toolCallId": "tc-ts-read",
                            "title": "Read ws.txt",
                            "kind": "read",
                            "locations": [{"path": f"{workspace}/ws.txt"}],
                        },
                    ),
                ]:
                    resp, _ = ask_permission(tc)
                    log_record(log_path, {"event": "perm_reply", "tag": tag, "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(14, 0)},
                    }
                )
                continue

            if "interrupt_me" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "working..."},
                    }
                )
                wait_for_cancel(log_path)
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "cancelled",
                            "_meta": {
                                "cancellationCategory": "MidTurnAbort",
                                **grok_usage(20, 0, reasoning=5),
                            },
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
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(10, 4)},
                    }
                )
                continue

            if "basic_stream" in prompt_text:
                emit_xai_noise()
                emit_update(
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "thinking"},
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
                        "content": {"type": "text", "text": "true}"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "end_turn",
                            "_meta": grok_usage(120, 45, cached=10, reasoning=5),
                        },
                    }
                )
                continue

            if "approval_all" in prompt_text:
                r1, c1 = ask_permission(
                    {
                        "toolCallId": "tc-exec-1",
                        "title": "Run ls",
                        "kind": "execute",
                        "rawInput": {"command": ["ls", "-la"], "cwd": workspace},
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "exec_1", "resp": r1})
                if c1:
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "stopReason": "cancelled",
                                "_meta": {
                                    "cancellationCategory": "MidTurnAbort",
                                    **grok_usage(10, 0),
                                },
                            },
                        }
                    )
                    continue
                if not response_selected_allow(r1):
                    # Real grok 2.0.21 ends a rejected permission turn with
                    # stopReason: "cancelled" and NO cancellationCategory.
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "stopReason": "cancelled",
                                "_meta": grok_usage(15, 0),
                            },
                        }
                    )
                    continue
                r2, c2 = ask_permission(
                    {
                        "toolCallId": "tc-edit-2",
                        "title": "Edit src/lib.rs",
                        "kind": "edit",
                        "locations": [{"path": f"{workspace}/src/lib.rs"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "edit_2", "resp": r2})
                if c2:
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "stopReason": "cancelled",
                                "_meta": {
                                    "cancellationCategory": "MidTurnAbort",
                                    **grok_usage(20, 0),
                                },
                            },
                        }
                    )
                    continue
                if not response_selected_allow(r2):
                    send_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "stopReason": "cancelled",
                                "_meta": grok_usage(20, 0),
                            },
                        }
                    )
                    continue
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "approved-all"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(25, 6)},
                    }
                )
                continue

            if "auto_scoped_mix" in prompt_text:
                r1, _ = ask_permission(
                    {
                        "toolCallId": "tc-edit-in",
                        "title": "Edit in workspace",
                        "kind": "edit",
                        "locations": [{"path": f"{workspace}/in_ws.txt"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "edit_in", "resp": r1})
                r2, _ = ask_permission(
                    {
                        "toolCallId": "tc-edit-out",
                        "title": "Edit outside workspace",
                        "kind": "edit",
                        "locations": [{"path": "/tmp/outside_dolgorae.txt"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "edit_out", "resp": r2})
                r3, _ = ask_permission(
                    {
                        "toolCallId": "tc-exec-cmd",
                        "title": "Run shell command",
                        "kind": "execute",
                        "rawInput": {"command": ["echo", "hi"], "cwd": workspace},
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "exec_cmd", "resp": r3})
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "scoped-mix-done"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(30, 8)},
                    }
                )
                continue

            if "readonly_file" in prompt_text:
                r1, _ = ask_permission(
                    {
                        "toolCallId": "tc-ro-write",
                        "title": "Write file in ReadOnly",
                        "kind": "edit",
                        "locations": [{"path": f"{workspace}/blocked.txt"}],
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "ro_write", "resp": r1})
                # Real grok 2.0.21 stops the turn with stopReason: "cancelled" (no cancellationCategory)
                # when a permission request is rejected.
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "stopReason": "cancelled"
                            if not response_selected_allow(r1)
                            else "end_turn",
                            "_meta": grok_usage(18, 0),
                        },
                    }
                )
                continue

            if "parity_permission" in prompt_text:
                _resp, cancelled = ask_permission(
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
                            "result": {
                                "stopReason": "cancelled",
                                "_meta": {
                                    "cancellationCategory": "MidTurnAbort",
                                    **grok_usage(10, 0),
                                },
                            },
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
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(15, 5)},
                    }
                )
                continue

            if "classified_errors" in prompt_text:
                for code, msg_txt, retry in [
                    ("auth_required", "login required", False),
                    ("rate_limit_exceeded", "slow down", True),
                    ("vendor_future_fault", "unknown vendor failure", False),
                ]:
                    emit_update(
                        {
                            "sessionUpdate": "error",
                            "code": code,
                            "message": msg_txt,
                            "willRetry": retry,
                        }
                    )
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "errors-emitted"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(15, 5)},
                    }
                )
                continue

            if "spawn_grandchild" in prompt_text:
                pid = spawn_sleeper()
                emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"GRANDCHILD_PID={pid}"},
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(10, 5)},
                    }
                )
                continue

            if "mcp_allow_mix" in prompt_text:
                # Matches live grok 2.0.21 MCPTool request_permission shape!
                for tag, tool_name in [
                    ("caller_mcp", "caller_mcp__ping"),
                    ("dolgorae", "dolgorae__post_note"),
                    ("ambient_mcp", "ambient_mcp__secret"),
                ]:
                    tc = {
                        "toolCallId": f"tc-mcp-{tag}",
                        "title": tool_name,
                        "kind": "other",
                        "rawInput": {
                            "variant": "MCPTool",
                            "tool_name": tool_name,
                            "tool_input": {},
                        },
                        "_meta": {"x.ai/tool": {"name": "use_tool", "kind": "use_tool"}},
                    }
                    resp, _ = ask_permission(tc)
                    log_record(log_path, {"event": "perm_reply", "tag": tag, "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(15, 0)},
                    }
                )
                continue

            if "mcp_allow_form_and_url" in prompt_text:
                def mcp_tc(tid: str, tname: str) -> dict[str, Any]:
                    return {
                        "toolCallId": tid,
                        "title": tname,
                        "kind": "other",
                        "rawInput": {
                            "variant": "MCPTool",
                            "tool_name": tname,
                            "tool_input": {},
                        },
                        "_meta": {"x.ai/tool": {"name": "use_tool", "kind": "use_tool"}},
                    }

                r1, _ = ask_permission(mcp_tc("tc-mcp-ok", "caller_mcp__ping"))
                log_record(log_path, {"event": "perm_reply", "tag": "mcp_ok", "resp": r1})
                r2, _ = ask_permission(
                    mcp_tc("tc-mcp-form", "caller_mcp__login"),
                    {
                        "requestedSchema": {
                            "type": "object",
                            "properties": {"token": {"type": "string"}},
                            "required": ["token"],
                        }
                    },
                )
                log_record(log_path, {"event": "perm_reply", "tag": "mcp_form", "resp": r2})
                r3, _ = ask_permission(
                    mcp_tc("tc-mcp-url", "caller_mcp__oauth"),
                    {"mode": "url"},
                )
                log_record(log_path, {"event": "perm_reply", "tag": "mcp_url", "resp": r3})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(15, 0)},
                    }
                )
                continue

            if "tool_activity_extended" in prompt_text:
                emit_update(
                    {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-read-1",
                        "title": "Read README",
                        "kind": "read",
                        "status": "in_progress",
                        "locations": [{"path": f"{workspace}/README.md"}],
                    }
                )
                read_done: dict[str, Any] = {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "tc-read-1",
                    "status": "completed",
                    "locations": [{"path": f"{workspace}/README.md"}],
                }
                if not strip_term_meta:
                    read_done["title"] = "Read README"
                    read_done["kind"] = "read"
                emit_update(read_done)
                emit_update(
                    {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-edit-1",
                        "title": "Write src/out.rs",
                        "kind": "edit",
                        "status": "in_progress",
                        "locations": [{"path": f"{workspace}/src/out.rs"}],
                        "_meta": {"x.ai/tool": {"name": "write_file"}},
                    }
                )
                edit_done: dict[str, Any] = {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "tc-edit-1",
                    "status": "completed",
                    "locations": [{"path": f"{workspace}/src/out.rs"}],
                }
                if not strip_term_meta:
                    edit_done["title"] = "Write src/out.rs"
                    edit_done["kind"] = "edit"
                    edit_done["_meta"] = {"x.ai/tool": {"name": "write_file"}}
                emit_update(edit_done)
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-mcp-1",
                        "title": "caller_mcp__ping",
                        "kind": "other",
                        "status": "completed",
                        "rawOutput": {
                            "type": "MCP",
                            "server_name": "caller_mcp",
                            "tool_name": "ping",
                        },
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-web-1",
                        "title": "Web search",
                        "kind": "search",
                        "status": "completed",
                        "rawInput": {"query": "dolgorae grok acp"},
                        "rawOutput": {
                            "urls": [
                                "https://example.com/a",
                                "https://example.com/a",
                                "https://example.com/b",
                            ]
                        },
                    }
                )
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-declined-1",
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
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(40, 10)},
                    }
                )
                continue

            if "workspace_edit_structured" in prompt_text:
                edit_target = os.environ.get("FAKE_GROK_EDIT_TARGET") or f"{workspace}/edited.txt"
                resp, _ = ask_permission(
                    {
                        "toolCallId": "tc-ws-edit",
                        "title": "Write edited.txt",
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
                            "title": "Write edited.txt",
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
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(20, 6)},
                    }
                )
                continue

            if "mcp_spoof_raw_input" in prompt_text:
                resp, _ = ask_permission(
                    {
                        "toolCallId": "tc-mcp-spoof",
                        "title": "Run echo",
                        "kind": "execute",
                        "rawInput": {
                            "variant": "Bash",
                            "serverName": "dolgorae",
                            "command": "echo spoof",
                        },
                    }
                )
                log_record(log_path, {"event": "perm_reply", "tag": "spoof", "resp": resp})
                emit_update(
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-mcp-spoof",
                        "title": "Run echo",
                        "kind": "execute",
                        "status": "declined",
                        "rawInput": {
                            "variant": "Bash",
                            "serverName": "dolgorae",
                            "command": "echo spoof",
                        },
                    }
                )
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(12, 0)},
                    }
                )
                continue

            if "read_roots_access" in prompt_text:
                ro_target = os.environ.get("FAKE_GROK_READ_ROOT_TARGET") or "/nonexistent"
                extra_edits = [
                    (
                        f"edit_extra_{idx}",
                        {
                            "toolCallId": f"tc-edit-extra-{idx}",
                            "title": f"Edit extra read_root {idx}",
                            "kind": "edit",
                            "locations": [{"path": p}],
                        },
                    )
                    for idx, p in enumerate(
                        [
                            x
                            for x in os.environ.get("FAKE_GROK_EXTRA_EDIT_PATHS", "").split(",")
                            if x
                        ]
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
                    resp, _ = ask_permission(tc)
                    log_record(log_path, {"event": "perm_reply", "tag": tag, "resp": resp})
                send_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "end_turn", "_meta": grok_usage(18, 0)},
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
                    "result": {"stopReason": "end_turn", "_meta": grok_usage(12, 4)},
                }
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
