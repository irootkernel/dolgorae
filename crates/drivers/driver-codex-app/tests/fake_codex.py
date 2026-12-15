#!/usr/bin/env python3
"""Offline fake `codex` executable for `driver-codex-app` integration tests.

Deliberately omits `"jsonrpc": "2.0"` from all stdout frames to match real
Codex 0.172.0 `app-server --stdio` behavior.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time


def log_event(record: dict) -> None:
    log_path = os.environ.get("FAKE_CODEX_LOG")
    if not log_path:
        return
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")


def emit(frame: dict) -> None:
    # Intentionally omit "jsonrpc" to verify tolerant parsing.
    sys.stdout.write(json.dumps(frame) + "\n")
    sys.stdout.flush()


def read_reply_for(expected_id: int) -> dict:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        log_event({"dir": "in", "msg": msg})
        if msg.get("id") == expected_id and "method" not in msg:
            return msg
    return {}


def main() -> int:
    args = sys.argv[1:]
    env_dump = os.environ.get("FAKE_CODEX_ENV_DUMP")
    if env_dump:
        with open(env_dump, "a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "args": args,
                        "AQUARIUM_CONTEXT": os.environ.get("AQUARIUM_CONTEXT"),
                        "DOLGORAE_ACTOR_TOKEN": os.environ.get("DOLGORAE_ACTOR_TOKEN"),
                        "DOLGORAE_LEAK": os.environ.get("DOLGORAE_LEAK"),
                    }
                )
                + "\n"
            )
    if args == ["--version"]:
        sys.stdout.write("codex-cli 0.172.0-fake\n")
        sys.stdout.flush()
        return 0

    log_event({"dir": "argv", "argv": sys.argv})
    pid_file = os.environ.get("FAKE_CODEX_PID_FILE")
    if pid_file:
        with open(pid_file, "w", encoding="utf-8") as pf:
            pf.write(f"{os.getpid()}\n")

    if args != ["app-server", "--stdio"]:
        sys.stderr.write(f"unexpected args: {args}\n")
        return 2

    thread_id = "thr-fake-001"
    turn_counter = 0
    workspace = "/tmp"
    injected_mcps: list[str] = []
    grandchild: subprocess.Popen | None = None

    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        msg = json.loads(raw)
        log_event({"dir": "in", "msg": msg})

        method = msg.get("method")
        req_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "initialize":
            emit(
                {
                    "id": req_id,
                    "result": {
                        "userAgent": "codex/0.172.0-fake",
                        "codexHome": "/tmp/fake-codex",
                        "platformFamily": "unix",
                        "platformOs": "macos",
                    },
                }
            )
            continue

        if method == "initialized":
            continue

        if method == "account/read":
            auth_mode = os.environ.get("FAKE_CODEX_AUTH_MODE", "chatgpt")
            if auth_mode == "unsupported":
                emit(
                    {
                        "id": req_id,
                        "error": {"code": -32601, "message": "method not found"},
                    }
                )
            elif auth_mode == "rpc_error":
                emit(
                    {
                        "id": req_id,
                        "error": {"code": -32000, "message": "backend account error"},
                    }
                )
            elif auth_mode == "apiKey":
                emit(
                    {
                        "id": req_id,
                        "result": {
                            "account": {"type": "apiKey"},
                            "requiresOpenaiAuth": False,
                        },
                    }
                )
            elif auth_mode == "login_required":
                emit(
                    {
                        "id": req_id,
                        "result": {
                            "account": None,
                            "requiresOpenaiAuth": True,
                        },
                    }
                )
            elif auth_mode == "unknown":
                emit({"id": req_id, "result": {}})
            elif auth_mode == "unrecognized":
                emit(
                    {
                        "id": req_id,
                        "result": {
                            "account": {"type": "enterprise_future"},
                            "requiresOpenaiAuth": False,
                        },
                    }
                )
            else:
                emit(
                    {
                        "id": req_id,
                        "result": {
                            "account": {"type": "chatgpt", "planType": "pro"},
                            "requiresOpenaiAuth": False,
                        },
                    }
                )
            continue

        if method == "config/read":
            if os.environ.get("FAKE_CODEX_CONFIG_READ_RPC_ERROR") == "1":
                emit(
                    {
                        "id": req_id,
                        "error": {"code": -32000, "message": "config read backend error"},
                    }
                )
            elif "FAKE_CODEX_CONFIG_READ_MCPS" in os.environ:
                raw_cfg = os.environ.get("FAKE_CODEX_CONFIG_READ_MCPS", "")
                cfg_mcps = {
                    n.strip(): {"command": "stub-mcp"}
                    for n in raw_cfg.split(",")
                    if n.strip()
                }
                emit(
                    {
                        "id": req_id,
                        "result": {"config": {"mcp_servers": cfg_mcps}, "origins": {}},
                    }
                )
            else:
                emit(
                    {
                        "id": req_id,
                        "error": {"code": -32601, "message": "method not found"},
                    }
                )
            continue

        if method == "mcpServerStatus/list":
            if params.get("threadId"):
                if os.environ.get("FAKE_CODEX_ATTACH_STATUS_RPC_ERROR") == "1":
                    emit(
                        {
                            "id": req_id,
                            "error": {"code": -32000, "message": "attach status rpc error"},
                        }
                    )
                    continue
                if os.environ.get("FAKE_CODEX_ATTACH_STATUS_INFINITE_PAGES") == "1":
                    cursor = params.get("cursor") or "0"
                    nxt = str(int(cursor) + 1)
                    emit(
                        {
                            "id": req_id,
                            "result": {
                                "data": [
                                    {
                                        "name": f"other_srv_{cursor}",
                                        "authStatus": "unsupported",
                                        "tools": {},
                                        "resources": [],
                                        "resourceTemplates": [],
                                    }
                                ],
                                "nextCursor": nxt,
                            },
                        }
                    )
                    continue
                if os.environ.get("FAKE_CODEX_ATTACH_PAGED") == "1" and not params.get("cursor"):
                    emit(
                        {
                            "id": req_id,
                            "result": {
                                "data": [
                                    {
                                        "name": "other_page1",
                                        "authStatus": "unsupported",
                                        "runtimeStatus": "connected",
                                        "toolsError": None,
                                        "tools": {},
                                        "resources": [],
                                        "resourceTemplates": [],
                                    }
                                ],
                                "nextCursor": "p2",
                            },
                        }
                    )
                    continue
                omit_set = {
                    s.strip()
                    for s in os.environ.get("FAKE_CODEX_ATTACH_OMIT", "").split(",")
                    if s.strip()
                }
                failed_set = {
                    s.strip()
                    for s in os.environ.get("FAKE_CODEX_ATTACH_FAILED", "").split(",")
                    if s.strip()
                }
                no_tools_set = {
                    s.strip()
                    for s in os.environ.get("FAKE_CODEX_ATTACH_NO_TOOLS_OBJ", "").split(",")
                    if s.strip()
                }
                tools_err_map: dict[str, str] = {}
                for part in os.environ.get("FAKE_CODEX_ATTACH_TOOLS_ERROR", "").split(","):
                    if "=" in part:
                        k, v = part.split("=", 1)
                        tools_err_map[k.strip()] = v.strip()
                tool_counts: dict[str, int] = {}
                for part in os.environ.get("FAKE_CODEX_ATTACH_TOOL_COUNTS", "").split(","):
                    if "=" in part:
                        k, v = part.split("=", 1)
                        tool_counts[k.strip()] = int(v.strip())
                data = []
                for name in injected_mcps:
                    if name in omit_set:
                        continue
                    count = tool_counts.get(name, 2)
                    entry: dict = {
                        "name": name,
                        "authStatus": "unsupported",
                        "runtimeStatus": "failed" if name in failed_set else "connected",
                        "toolsError": tools_err_map.get(name),
                        "resources": [],
                        "resourceTemplates": [],
                    }
                    if name not in no_tools_set:
                        entry["tools"] = {
                            f"{name}_tool_{idx}": {"name": f"{name}_tool_{idx}"}
                            for idx in range(count)
                        }
                    data.append(entry)
                emit({"id": req_id, "result": {"data": data, "nextCursor": None}})
                continue
            if os.environ.get("FAKE_CODEX_MCP_STATUS_UNSUPPORTED") == "1":
                emit(
                    {
                        "id": req_id,
                        "error": {"code": -32601, "message": "method not found"},
                    }
                )
                continue
            if os.environ.get("FAKE_CODEX_MCP_STATUS_RPC_ERROR") == "1":
                emit(
                    {
                        "id": req_id,
                        "error": {"code": -32000, "message": "mcp status backend error"},
                    }
                )
                continue
            if os.environ.get("FAKE_CODEX_MCP_STATUS_MIDPAGE_ERROR") == "1":
                if not params.get("cursor"):
                    emit(
                        {
                            "id": req_id,
                            "result": {
                                "data": [
                                    {
                                        "name": "page1_srv",
                                        "authStatus": "unsupported",
                                        "tools": {},
                                        "resources": [],
                                        "resourceTemplates": [],
                                    }
                                ],
                                "nextCursor": "p2",
                            },
                        }
                    )
                else:
                    emit(
                        {
                            "id": req_id,
                            "error": {"code": -32000, "message": "mid-page mcp status error"},
                        }
                    )
                continue
            if os.environ.get("FAKE_CODEX_MCP_STATUS_INFINITE_PAGES") == "1":
                cursor = params.get("cursor") or "0"
                nxt = str(int(cursor) + 1)
                emit(
                    {
                        "id": req_id,
                        "result": {
                            "data": [{"name": f"paged_srv_{cursor}", "authStatus": "unsupported"}],
                            "nextCursor": nxt,
                        },
                    }
                )
                continue
            raw_mcps = os.environ.get("FAKE_CODEX_USER_MCPS", "")
            names = [n.strip() for n in raw_mcps.split(",") if n.strip()]
            data = [{"name": n, "authStatus": "unsupported"} for n in names]
            if os.environ.get("FAKE_CODEX_INCLUDE_PLUGIN_AND_APP_MCPS") == "1":
                data.append(
                    {
                        "name": "codex_app",
                        "pluginId": "codex-app-tools@openai-bundled",
                        "httpOrigin": None,
                        "authStatus": "unsupported",
                    }
                )
                data.append(
                    {
                        "name": "codex_apps",
                        "pluginId": None,
                        "httpOrigin": "https://chatgpt.com",
                        "authStatus": "bearerToken",
                    }
                )
            emit({"id": req_id, "result": {"data": data, "nextCursor": None}})
            continue

        if method == "skills/list":
            if os.environ.get("FAKE_CODEX_SKILLS_EXIT_CRASH") == "1":
                return 17
            if os.environ.get("FAKE_CODEX_SKILLS_UNSUPPORTED") == "1":
                emit(
                    {
                        "id": req_id,
                        "error": {"code": -32601, "message": "method not found"},
                    }
                )
                continue
            raw_skills = os.environ.get("FAKE_CODEX_SKILLS", "shared-skill")
            skill_names = [s.strip() for s in raw_skills.split(",") if s.strip()]
            emit(
                {
                    "id": req_id,
                    "result": {
                        "data": [
                            {
                                "cwd": workspace,
                                "skills": [
                                    {"name": s, "path": f"/home/fake/.agents/skills/{s}", "enabled": True}
                                    for s in skill_names
                                ],
                            }
                        ]
                    },
                }
            )
            continue

        if method == "thread/start":
            workspace = params.get("cwd", workspace)
            req_sandbox = params.get("sandbox", "workspace-write")
            cfg = params.get("config") or {}
            mcp_cfg = cfg.get("mcp_servers") or {}
            injected_mcps = [
                name
                for name, entry in mcp_cfg.items()
                if isinstance(entry, dict)
                and entry.get("enabled") is not False
                and "command" in entry
            ]
            sw = cfg.get("sandbox_workspace_write") or {}
            ignore_cfg = os.environ.get("FAKE_CODEX_IGNORE_SANDBOX_CONFIG") == "1"
            extra_root = os.environ.get("FAKE_CODEX_EXTRA_WRITABLE_ROOT")
            omit_roots = os.environ.get("FAKE_CODEX_OMIT_WRITABLE_ROOTS") == "1"
            cwd_root = os.environ.get("FAKE_CODEX_WRITABLE_ROOTS_CWD") == "1"
            if req_sandbox == "read-only":
                sandbox_res = {"type": "readOnly", "networkAccess": False}
            else:
                sandbox_res = {
                    "type": "workspaceWrite",
                    "excludeSlashTmp": False if ignore_cfg else bool(sw.get("exclude_slash_tmp", False)),
                    "excludeTmpdirEnvVar": False if ignore_cfg else bool(sw.get("exclude_tmpdir_env_var", False)),
                    "networkAccess": True if ignore_cfg else bool(sw.get("network_access", False)),
                }
                if not omit_roots:
                    if extra_root:
                        roots = [extra_root]
                    elif cwd_root:
                        roots = [workspace]
                    else:
                        roots = list(sw.get("writable_roots", []))
                    sandbox_res["writableRoots"] = roots
            omit_eph = os.environ.get("FAKE_CODEX_OMIT_EPHEMERAL") == "1"
            thread_obj = {"id": thread_id}
            if not omit_eph:
                thread_obj["ephemeral"] = bool(params.get("ephemeral", False))
            res_obj = {
                "thread": thread_obj,
                "cwd": workspace,
                "model": params.get("model", "codex-fake-model"),
                "reasoningEffort": "medium",
                "sandbox": sandbox_res,
                "approvalPolicy": params.get("approvalPolicy", "on-request"),
            }
            if os.environ.get("FAKE_CODEX_OMIT_INSTRUCTION_SOURCES") != "1":
                res_obj["instructionSources"] = ["/home/fake/.codex/AGENTS.md"]
            raw_plugins = os.environ.get("FAKE_CODEX_DISABLED_PLUGINS", "")
            res_obj["disabledPluginIds"] = [p.strip() for p in raw_plugins.split(",") if p.strip()]
            if os.environ.get("FAKE_CODEX_UNREMOVABLE_WEB_SEARCH") == "1":
                res_obj["webSearch"] = "live"
            raw_ws_val = os.environ.get("FAKE_CODEX_RAW_WEB_SEARCH")
            if raw_ws_val is not None:
                res_obj["webSearch"] = json.loads(raw_ws_val)
            emit({"id": req_id, "result": res_obj})
            continue

        if method == "thread/resume":
            thread_id = params.get("threadId", thread_id)
            turn_counter = max(turn_counter, 100)
            workspace = params.get("cwd", workspace)
            req_sandbox = params.get("sandbox", "workspace-write")
            cfg = params.get("config") or {}
            mcp_cfg = cfg.get("mcp_servers") or {}
            injected_mcps = [
                name
                for name, entry in mcp_cfg.items()
                if isinstance(entry, dict)
                and entry.get("enabled") is not False
                and "command" in entry
            ]
            sw = cfg.get("sandbox_workspace_write") or {}
            ignore_cfg = os.environ.get("FAKE_CODEX_IGNORE_SANDBOX_CONFIG") == "1"
            extra_root = os.environ.get("FAKE_CODEX_EXTRA_WRITABLE_ROOT")
            omit_roots = os.environ.get("FAKE_CODEX_OMIT_WRITABLE_ROOTS") == "1"
            cwd_root = os.environ.get("FAKE_CODEX_WRITABLE_ROOTS_CWD") == "1"
            if req_sandbox == "read-only":
                sandbox_res = {"type": "readOnly", "networkAccess": False}
            else:
                sandbox_res = {
                    "type": "workspaceWrite",
                    "excludeSlashTmp": False if ignore_cfg else bool(sw.get("exclude_slash_tmp", False)),
                    "excludeTmpdirEnvVar": False if ignore_cfg else bool(sw.get("exclude_tmpdir_env_var", False)),
                    "networkAccess": True if ignore_cfg else bool(sw.get("network_access", False)),
                }
                if not omit_roots:
                    if extra_root:
                        roots = [extra_root]
                    elif cwd_root:
                        roots = [workspace]
                    else:
                        roots = list(sw.get("writable_roots", []))
                    sandbox_res["writableRoots"] = roots
            omit_eph = os.environ.get("FAKE_CODEX_OMIT_EPHEMERAL") == "1"
            thread_obj = {"id": thread_id}
            if not omit_eph:
                thread_obj["ephemeral"] = False
            res_obj = {
                "thread": thread_obj,
                "cwd": workspace,
                "model": params.get("model", "codex-fake-model"),
                "sandbox": sandbox_res,
                "approvalPolicy": params.get("approvalPolicy", "on-request"),
            }
            if os.environ.get("FAKE_CODEX_OMIT_INSTRUCTION_SOURCES") != "1":
                res_obj["instructionSources"] = ["/home/fake/.codex/AGENTS.md"]
            raw_plugins = os.environ.get("FAKE_CODEX_DISABLED_PLUGINS", "")
            res_obj["disabledPluginIds"] = [p.strip() for p in raw_plugins.split(",") if p.strip()]
            if os.environ.get("FAKE_CODEX_UNREMOVABLE_WEB_SEARCH") == "1":
                res_obj["webSearch"] = "live"
            raw_ws_val = os.environ.get("FAKE_CODEX_RAW_WEB_SEARCH")
            if raw_ws_val is not None:
                res_obj["webSearch"] = json.loads(raw_ws_val)
            emit({"id": req_id, "result": res_obj})
            continue

        if method == "turn/interrupt":
            target_turn = params.get("turnId", "turn-1")
            emit({"id": req_id, "result": {"interrupted": True}})
            emit(
                {
                    "method": "turn/completed",
                    "params": {
                        "threadId": thread_id,
                        "turn": {"id": target_turn, "status": "interrupted"},
                    },
                }
            )
            continue

        if method == "turn/start":
            inputs = params.get("input") or []
            prompt = inputs[0].get("text", "") if inputs else ""

            if prompt == "reject_turn_quota":
                emit(
                    {
                        "id": req_id,
                        "error": {
                            "code": -32000,
                            "message": "usage limit reached",
                            "data": {"codexErrorInfo": "usageLimitExceeded"},
                        },
                    }
                )
                continue

            turn_counter += 1
            turn_id = f"turn-{turn_counter}"

            if prompt == "ack_then_exit":
                sys.stderr.write("fatal: exited immediately after turn/start ack\n")
                sys.stderr.flush()
                emit({"id": req_id, "result": {"turn": {"id": turn_id}}})
                return 42

            if prompt == "slow_turn_ack":
                time.sleep(0.25)

            emit({"id": req_id, "result": {"turn": {"id": turn_id}}})
            emit(
                {
                    "method": "turn/started",
                    "params": {"threadId": thread_id, "turn": {"id": turn_id}},
                }
            )

            if prompt == "parity_permission":
                emit(
                    {
                        "id": 901,
                        "method": "item/commandExecution/requestApproval",
                        "params": {
                            "turnId": turn_id,
                            "command": ["echo", "parity"],
                            "cwd": workspace,
                            "reason": "Parity permission check",
                        },
                    }
                )
                read_reply_for(901)
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {"id": "msg-pp", "type": "agentMessage", "text": "parity-ok"},
                        },
                    }
                )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "parity_question":
                emit(
                    {
                        "id": 902,
                        "method": "item/tool/requestUserInput",
                        "params": {
                            "turnId": turn_id,
                            "questions": [
                                {
                                    "id": "q-parity",
                                    "header": "Confirm",
                                    "question": "Proceed?",
                                    "isSecret": False,
                                    "isOther": True,
                                    "options": [{"label": "Yes", "description": "Continue"}],
                                }
                            ],
                        },
                    }
                )
                read_reply_for(902)
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {"id": "msg-pq", "type": "agentMessage", "text": "question-ok"},
                        },
                    }
                )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "classified_errors":
                for code, msg in [
                    ("unauthorized", "session expired"),
                    ("rateLimitExceeded", "slow down"),
                    ("vendorFutureFault", "unobserved upstream fault"),
                ]:
                    emit(
                        {
                            "method": "error",
                            "params": {
                                "turnId": turn_id,
                                "error": {
                                    "message": msg,
                                    "codexErrorInfo": code,
                                },
                                "willRetry": code == "rateLimitExceeded",
                            },
                        }
                    )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "workspace_edit_no_shell":
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "fc-edit-1",
                                "type": "fileChange",
                                "status": "completed",
                                "changes": [
                                    {"path": "created.txt", "kind": "add"},
                                    {"path": "existing.txt", "kind": "modify"},
                                ],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "msg-edit-1",
                                "type": "agentMessage",
                                "text": '{"ok": true}',
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "basic_stream":
                emit(
                    {
                        "method": "item/started",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "cmd-1",
                                "type": "commandExecution",
                                "command": ["echo", "hello"],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/commandExecution/outputDelta",
                        "params": {
                            "turnId": turn_id,
                            "itemId": "cmd-1",
                            "delta": "hello\n",
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "cmd-1",
                                "type": "commandExecution",
                                "command": ["echo", "hello"],
                                "exitCode": 0,
                                "aggregatedOutput": "hello\n",
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "fc-1",
                                "type": "fileChange",
                                "changes": [{"path": "src/lib.rs", "kind": "modify"}],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/agentMessage/delta",
                        "params": {"turnId": turn_id, "itemId": "msg-1", "delta": "{\"ok\":"},
                    }
                )
                emit(
                    {
                        "method": "item/agentMessage/delta",
                        "params": {"turnId": turn_id, "itemId": "msg-1", "delta": "true}"},
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "msg-1",
                                "type": "agentMessage",
                                "text": "{\"ok\":true}",
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "thread/tokenUsage/updated",
                        "params": {
                            "turnId": turn_id,
                            "tokenUsage": {
                                "total": {
                                    "inputTokens": 120,
                                    "outputTokens": 30,
                                    "cachedInputTokens": 10,
                                    "reasoningOutputTokens": 5,
                                }
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "vendor/futureMetric",
                        "params": {"turnId": turn_id, "score": 99},
                    }
                )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "interactive_all":
                # 1. Command approval
                emit(
                    {
                        "id": 101,
                        "method": "item/commandExecution/requestApproval",
                        "params": {
                            "turnId": turn_id,
                            "command": ["cargo", "check"],
                            "cwd": workspace,
                            "reason": "Run check",
                        },
                    }
                )
                read_reply_for(101)

                # 2. File change approval (real Codex 0.172.0 schema: item/started carries changes, requestApproval has only itemId + grantRoot)
                emit(
                    {
                        "method": "item/started",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "fc-item-102",
                                "type": "fileChange",
                                "changes": [
                                    {
                                        "path": "src/main.rs",
                                        "kind": {"type": "update", "move_path": "src/app.rs"},
                                        "diff": "@@ -1 +1 @@",
                                    }
                                ],
                            },
                        },
                    }
                )
                emit(
                    {
                        "id": 102,
                        "method": "item/fileChange/requestApproval",
                        "params": {
                            "threadId": thread_id,
                            "turnId": turn_id,
                            "itemId": "fc-item-102",
                            "startedAtMs": 1700000000000,
                            "reason": "Update main",
                            "grantRoot": workspace,
                        },
                    }
                )
                read_reply_for(102)

                # 3. Permissions request matching Codex 0.172.0 schema (native grant stays driver-side)
                emit(
                    {
                        "id": 103,
                        "method": "item/permissions/requestApproval",
                        "params": {
                            "turnId": turn_id,
                            "reason": "Need network and fs read",
                            "permissions": {
                                "fileSystem": {"read": [workspace], "write": []},
                                "network": {"enabled": True},
                                "opaqueNativeToken": "SECRET_NATIVE_GRANT_PROFILE",
                            },
                        },
                    }
                )
                read_reply_for(103)

                # 4. Secret user question
                emit(
                    {
                        "id": 104,
                        "method": "item/tool/requestUserInput",
                        "params": {
                            "turnId": turn_id,
                            "questions": [
                                {
                                    "id": "q-secret",
                                    "header": "API Key",
                                    "question": "Enter token",
                                    "isSecret": True,
                                    "isOther": True,
                                    "options": [{"label": "use-env", "description": "Read env"}],
                                }
                            ],
                        },
                    }
                )
                read_reply_for(104)

                # 5. MCP elicitation
                emit(
                    {
                        "id": 105,
                        "method": "mcpServer/elicitation/request",
                        "params": {
                            "turnId": turn_id,
                            "serverName": "vault-mcp",
                            "message": "Confirm lease",
                            "requestedSchema": {"type": "object"},
                        },
                    }
                )
                read_reply_for(105)

                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "auto_scoped_mix":
                # Emit item/started for real Codex 0.172.0 fileChange schema (PatchChangeKind object + cached by itemId)
                for item_id, change_obj in [
                    ("fc-201", {"path": f"{workspace}/inside.rs", "kind": {"type": "add"}}),
                    ("fc-202", {"path": "../escape.rs", "kind": {"type": "update"}}),
                    ("fc-209", {"path": f"{workspace}/inside_bad_root.rs", "kind": {"type": "update"}}),
                    (
                        "fc-210",
                        {
                            "path": f"{workspace}/a.rs",
                            "kind": {"type": "update", "move_path": "/etc/escaped.rs"},
                        },
                    ),
                ]:
                    emit(
                        {
                            "method": "item/started",
                            "params": {
                                "turnId": turn_id,
                                "item": {
                                    "id": item_id,
                                    "type": "fileChange",
                                    "changes": [change_obj],
                                },
                            },
                        }
                    )
                requests = [
                    (
                        201,
                        "item/fileChange/requestApproval",
                        {
                            "threadId": thread_id,
                            "turnId": turn_id,
                            "itemId": "fc-201",
                            "startedAtMs": 1700000000001,
                            "grantRoot": workspace,
                        },
                    ),
                    (
                        202,
                        "item/fileChange/requestApproval",
                        {
                            "threadId": thread_id,
                            "turnId": turn_id,
                            "itemId": "fc-202",
                            "startedAtMs": 1700000000002,
                        },
                    ),
                    (
                        203,
                        "item/commandExecution/requestApproval",
                        {
                            "turnId": turn_id,
                            "command": ["ls"],
                            "cwd": workspace,
                        },
                    ),
                    (
                        204,
                        "item/commandExecution/requestApproval",
                        {
                            "turnId": turn_id,
                            "command": ["cat", "/etc/hosts"],
                            "cwd": "/etc",
                        },
                    ),
                    (
                        205,
                        "item/permissions/requestApproval",
                        {
                            "turnId": turn_id,
                            "permissions": {"network": {"enabled": True}},
                        },
                    ),
                    (
                        206,
                        "mcpServer/elicitation/request",
                        {
                            "turnId": turn_id,
                            "serverName": "srv",
                            "message": "confirm",
                        },
                    ),
                    (
                        207,
                        "item/tool/requestUserInput",
                        {
                            "turnId": turn_id,
                            "questions": [{"id": "q1", "question": "continue?"}],
                        },
                    ),
                    (
                        208,
                        "item/commandExecution/requestApproval",
                        {
                            "turnId": turn_id,
                            "command": ["curl", "https://api.example.com"],
                            "cwd": workspace,
                            "reason": "Outbound network request",
                            "networkApprovalContext": {
                                "host": "api.example.com",
                                "protocol": "https",
                            },
                        },
                    ),
                    (
                        209,
                        "item/fileChange/requestApproval",
                        {
                            "threadId": thread_id,
                            "turnId": turn_id,
                            "itemId": "fc-209",
                            "startedAtMs": 1700000000009,
                            "grantRoot": "/etc",
                        },
                    ),
                    (
                        210,
                        "item/fileChange/requestApproval",
                        {
                            "threadId": thread_id,
                            "turnId": turn_id,
                            "itemId": "fc-210",
                            "startedAtMs": 1700000000010,
                        },
                    ),
                ]
                for rid, rmethod, rparams in requests:
                    emit({"id": rid, "method": rmethod, "params": rparams})
                    read_reply_for(rid)
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "readonly_file":
                emit(
                    {
                        "method": "item/started",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "fc-301",
                                "type": "fileChange",
                                "changes": [{"path": f"{workspace}/ok.rs", "kind": "modify"}],
                            },
                        },
                    }
                )
                emit(
                    {
                        "id": 301,
                        "method": "item/fileChange/requestApproval",
                        "params": {
                            "threadId": thread_id,
                            "turnId": turn_id,
                            "itemId": "fc-301",
                            "startedAtMs": 1700000000301,
                        },
                    }
                )
                read_reply_for(301)
                # Also verify ReadOnly hard-denies filesystem write permission escalation
                emit(
                    {
                        "id": 302,
                        "method": "item/permissions/requestApproval",
                        "params": {
                            "turnId": turn_id,
                            "reason": "Request write permission",
                            "permissions": {
                                "fileSystem": {"read": [workspace], "write": [workspace]},
                                "network": {"enabled": False},
                            },
                        },
                    }
                )
                read_reply_for(302)
                # Also verify ReadOnly hard-denies fileSystem.entries write permission escalation
                emit(
                    {
                        "id": 304,
                        "method": "item/permissions/requestApproval",
                        "params": {
                            "turnId": turn_id,
                            "reason": "Request write entry permission",
                            "permissions": {
                                "fileSystem": {
                                    "entries": [{"path": workspace, "access": "write"}]
                                },
                                "network": {"enabled": False},
                            },
                        },
                    }
                )
                read_reply_for(304)
                # Also verify unknown server request receives immediate JSON-RPC error without hanging
                emit(
                    {
                        "id": 303,
                        "method": "vendor/unknownReverseRequest",
                        "params": {"turnId": turn_id, "detail": "future"},
                    }
                )
                read_reply_for(303)
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "server_resolved_race":
                emit(
                    {
                        "id": 901,
                        "method": "item/commandExecution/requestApproval",
                        "params": {
                            "turnId": turn_id,
                            "command": ["echo", "race"],
                            "cwd": workspace,
                        },
                    }
                )
                time.sleep(0.05)
                emit(
                    {
                        "method": "serverRequest/resolved",
                        "params": {"requestId": 901, "turnId": turn_id},
                    }
                )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "interrupt_me":
                # Keep reading stdin until turn/interrupt arrives.
                continue

            if prompt == "crash_now":
                sys.stderr.write("fatal: simulated codex crash\n")
                sys.stderr.flush()
                emit(
                    {
                        "method": "error",
                        "params": {
                            "turnId": turn_id,
                            "error": {"message": "simulated upstream failure"},
                            "willRetry": False,
                        },
                    }
                )
                return 42

            if prompt == "mcp_allow_mix":
                for rid, srv in [
                    (301, "caller_mcp"),
                    (302, "dolgorae"),
                    (303, "ambient_mcp"),
                ]:
                    emit(
                        {
                            "id": rid,
                            "method": "mcpServer/elicitation/request",
                            "params": {
                                "turnId": turn_id,
                                "threadId": thread_id,
                                "serverName": srv,
                                "message": f"Allow MCP tool call to {srv}",
                            },
                        }
                    )
                    read_reply_for(rid)
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "mcp_allow_named_mcp":
                emit(
                    {
                        "id": 311,
                        "method": "mcpServer/elicitation/request",
                        "params": {
                            "turnId": turn_id,
                            "threadId": thread_id,
                            "serverName": "mcp",
                            "message": "Explicit serverName mcp",
                        },
                    }
                )
                read_reply_for(311)
                emit(
                    {
                        "id": 312,
                        "method": "mcpServer/elicitation/request",
                        "params": {
                            "turnId": turn_id,
                            "threadId": thread_id,
                            "message": "Missing serverName must not match mcp",
                        },
                    }
                )
                read_reply_for(312)
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "mcp_allow_form_and_url":
                emit(
                    {
                        "id": 321,
                        "method": "mcpServer/elicitation/request",
                        "params": {
                            "turnId": turn_id,
                            "threadId": thread_id,
                            "serverName": "caller_mcp",
                            "message": "Approve tool call",
                            "requestedSchema": {"type": "object"},
                        },
                    }
                )
                read_reply_for(321)
                emit(
                    {
                        "id": 322,
                        "method": "mcpServer/elicitation/request",
                        "params": {
                            "turnId": turn_id,
                            "threadId": thread_id,
                            "serverName": "caller_mcp",
                            "mode": "form",
                            "message": "Enter secret token",
                            "requestedSchema": {
                                "type": "object",
                                "properties": {"token": {"type": "string"}},
                                "required": ["token"],
                            },
                        },
                    }
                )
                read_reply_for(322)
                emit(
                    {
                        "id": 323,
                        "method": "mcpServer/elicitation/request",
                        "params": {
                            "turnId": turn_id,
                            "threadId": thread_id,
                            "serverName": "caller_mcp",
                            "mode": "url",
                            "url": "https://example.invalid/oauth",
                            "message": "Complete OAuth in browser",
                        },
                    }
                )
                read_reply_for(323)
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "tool_activity_extended":
                emit(
                    {
                        "method": "item/started",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "cmd-read-1",
                                "type": "commandExecution",
                                "command": "cat README.md && rg wal src",
                                "cwd": workspace,
                                "status": "inProgress",
                                "commandActions": [
                                    {
                                        "type": "read",
                                        "command": "cat README.md",
                                        "name": "README.md",
                                        "path": "README.md",
                                    }
                                ],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "cmd-read-1",
                                "type": "commandExecution",
                                "command": "cat README.md && rg wal src",
                                "cwd": workspace,
                                "status": "completed",
                                "exitCode": 0,
                                "aggregatedOutput": "ok",
                                "commandActions": [
                                    {
                                        "type": "read",
                                        "command": "cat README.md",
                                        "name": "README.md",
                                        "path": "README.md",
                                    },
                                    {
                                        "type": "search",
                                        "command": "rg wal src",
                                        "path": "src",
                                        "query": "wal",
                                    },
                                    {
                                        "type": "listFiles",
                                        "command": "ls docs",
                                        "path": "docs",
                                    },
                                ],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "fc-write-1",
                                "type": "fileChange",
                                "status": "completed",
                                "changes": [
                                    {
                                        "path": "src/old.rs",
                                        "kind": {"type": "update", "move_path": "src/new.rs"},
                                        "diff": "--- a/src/old.rs\n+++ b/src/new.rs\n",
                                    }
                                ],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "mcp-call-1",
                                "type": "mcpToolCall",
                                "server": "docs_mcp",
                                "tool": "lookup_spec",
                                "arguments": {"token": "SUPER_SECRET_ARG"},
                                "status": "completed",
                                "summary": "Spec looked up",
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/started",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "ws-1",
                                "type": "webSearch",
                                "query": "sqlite wal mode",
                                "action": {"type": "search", "query": "sqlite wal mode"},
                                "results": None,
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "ws-1",
                                "type": "webSearch",
                                "query": "sqlite wal mode",
                                "action": {"type": "search", "query": "sqlite wal mode"},
                                "results": [
                                    {"title": "WAL", "url": "https://sqlite.org/wal.html"},
                                    {"title": "WAL dup", "url": "https://sqlite.org/wal.html"},
                                    {"title": "Rusqlite", "url": "https://docs.rs/rusqlite"},
                                ],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "ws-open-1",
                                "type": "webSearch",
                                "query": "",
                                "action": {
                                    "type": "openPage",
                                    "url": "https://sqlite.org/wal.html",
                                },
                                "results": None,
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "ws-find-1",
                                "type": "webSearch",
                                "query": "",
                                "action": {
                                    "type": "findInPage",
                                    "url": "https://docs.rs/rusqlite",
                                    "pattern": "Connection",
                                },
                                "results": None,
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "img-1",
                                "type": "imageView",
                                "path": "assets/diagram.png",
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "cmd-declined-1",
                                "type": "commandExecution",
                                "command": "rm -rf /tmp/forbidden",
                                "cwd": workspace,
                                "status": "declined",
                                "exitCode": 1,
                                "commandActions": [],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "cmd-failed-1",
                                "type": "commandExecution",
                                "command": "false",
                                "cwd": workspace,
                                "status": "failed",
                                "exitCode": 1,
                                "commandActions": [],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "cmd-nonzero-1",
                                "type": "commandExecution",
                                "command": "test -f missing",
                                "cwd": workspace,
                                "status": "completed",
                                "exitCode": 2,
                                "commandActions": [],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "fc-declined-1",
                                "type": "fileChange",
                                "status": "declined",
                                "changes": [
                                    {"path": "/etc/hosts", "kind": "update", "diff": "..."}
                                ],
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            if prompt == "spawn_grandchild":
                grandchild = subprocess.Popen(
                    [sys.executable, "-c", "import time; time.sleep(60)"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                emit(
                    {
                        "method": "item/completed",
                        "params": {
                            "turnId": turn_id,
                            "item": {
                                "id": "gc-msg",
                                "type": "agentMessage",
                                "text": f"GRANDCHILD_PID={grandchild.pid}",
                            },
                        },
                    }
                )
                emit(
                    {
                        "method": "turn/completed",
                        "params": {"turn": {"id": turn_id, "status": "completed"}},
                    }
                )
                continue

            emit(
                {
                    "method": "turn/completed",
                    "params": {"turn": {"id": turn_id, "status": "completed"}},
                }
            )

    if grandchild is not None:
        grandchild.terminate()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
