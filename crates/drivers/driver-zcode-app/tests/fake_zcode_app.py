#!/usr/bin/env python3
"""Offline fake of the ZCode app-server and of the bundle's decryption helper.

It follows docs/protocol/drivers-v2.md section 3b and is strict: unknown arguments end the
process, unknown request fields fail with -32602, and a wrong reply fails the turn.

It runs in two ways:
  fake_zcode_app.py app-server --stdio          as a DOLGORAE_ZCODE_BIN override
  ZCode.app/Contents/MacOS/ZCode <arguments>    through the wrapper of make_fake_install.py

An optional JSON file configures it: $FAKE_ZCODE_CONFIG, or Contents/Resources/fake.json in the
bundle, because the decryption helper starts with an empty environment. Keys:
  record        JSONL file that receives every start, incoming frame, and helper request
  record_env    names of the environment variables to record (default: none, because the others
                can hold real secrets of the developer)
  expected_key  the only accepted Coding Plan key (default: any key)
  helper        {"key": text, "exit": code, "stderr": text, "sleep": seconds}
  resume_model  {"providerId", "modelId"} that a resumed session has stored
  create_mode   permission mode that session/create reports, or null for none
  resume_mode   permission mode that a resumed session has stored, or null for none
  set_mode      permission mode that session/setMode reports, or null for none
  resume_level  reasoning level that a resumed session has stored, or null for none
  default_level default reasoning level of every model, or null for none
  refuse_level  reasoning level that is offered but refused by session/setThoughtLevel
  slow_close    session/close waits and then asks for a permission before it answers
  version       output of --version
"""

import hashlib
import json
import os
import pathlib
import queue
import stat
import subprocess
import sys
import threading
import time

PLAN_PROVIDER = "account:zai-individual-coding-plan"
PLAN_MODE = "individual-coding-plan"
FREE_TEXT = "__zcode_free_text__"
LEVELS = {
    "GLM-5.4": ["low", "high", "max"],
    "GLM-5.3": ["low", "high", "max"],
}
EMPTY_PERSONAL = {
    "schemaVersion": 1,
    "config": {
        "providerConfigRules": {"providerRules": []},
        "modelConfigRules": {"providerModelRules": [], "manualProviderModelRules": []},
    },
}
BUILT_IN_TOOLS = {
    "Agent", "AskUserQuestion", "Bash", "CronCreate", "CronDelete", "CronList", "CronUpdate",
    "Edit", "EnterPlanMode", "ExitPlanMode", "Read", "ReadTopicResource", "SendMessage", "Skill",
    "TaskStop", "TodoRead", "TodoWrite", "WaitForMcpServers", "WebFetch", "WebSearch", "Write",
}  # fmt: skip
SESSION_LISTS = {"mcpServers", "toolAllowlist", "toolDenylist", "additionalDirectories"}
# Method: (required fields, optional fields).
REQUESTS = {
    "provider/updateAccountConfig": (
        {"revision", "basedOnZCodeBuiltinRevision", "providers", "states"},
        set(),
    ),
    "session/create": (
        {"workspace", "mode", "model"},
        {"thoughtLevel", "persistence", "titleGenerationEnabled"} | SESSION_LISTS,
    ),
    "session/resume": ({"sessionId", "workspace"}, {"thoughtLevel"} | SESSION_LISTS),
    "session/subscribe": ({"sessionId", "deliveryKind"}, {"afterSeq", "includeSnapshot"}),
    "session/send": ({"sessionId", "content", "inputId"}, {"attachments"}),
    "session/setMode": ({"sessionId", "mode"}, {"expectedRevision"}),
    "session/setModel": (
        {"sessionId", "model"},
        {"expectedRevision", "persistAsWorkspaceLastUsed"},
    ),
    "session/setThoughtLevel": (
        {"sessionId", "thoughtLevel"},
        {"expectedRevision", "persistAsWorkspaceLastUsed"},
    ),
    "session/stop": ({"sessionId"}, set()),
    "session/close": ({"sessionId"}, set()),
}
THREADED = {"session/create", "session/resume", "session/send", "session/close"}
SLOW_ACK = {"slow_turn_ack", "wait_for_stop", "ignore_stop"}
NO_TURN = ""
PREFERENCES = {
    "nativeSearchEnhancementsEnabled": False,
    "toolSearchMode": "off",
    "memoryEnabled": False,
    "askUserQuestionAutoResolutionEnabled": False,
    "agentAlwaysBackgroundEnabled": False,
}


class RpcError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class ContractViolation(Exception):
    """The driver sent something that the real app-server would not accept."""


def check_fields(value, required, optional, what):
    if not isinstance(value, dict):
        raise RpcError(-32602, f"{what}: expected an object")
    unknown = value.keys() - required - optional
    if unknown:
        raise RpcError(-32602, f"{what}: unrecognized_keys {sorted(unknown)}")
    if required - value.keys():
        raise RpcError(-32602, f"{what}: missing {sorted(required - value.keys())}")


def expect(condition, message):
    if not condition:
        raise ContractViolation(message)


class Config:
    def __init__(self):
        executable = os.environ.pop("FAKE_ZCODE_EXECUTABLE", None)
        self.bundle = pathlib.Path(executable).parents[2] if executable else None
        path = os.environ.get("FAKE_ZCODE_CONFIG")
        if path is None and self.bundle:
            path = self.bundle / "Contents" / "Resources" / "fake.json"
        values = {}
        if path and os.path.exists(path):
            with open(path, encoding="utf-8") as file:
                values = json.load(file)
        self.record_path = values.get("record")
        self.record_env = values.get("record_env", [])
        self.expected_key = values.get("expected_key")
        self.helper = values.get("helper", {})
        self.resume_model = values.get(
            "resume_model", {"providerId": PLAN_PROVIDER, "modelId": "GLM-5.4"}
        )
        self.create_mode = values.get("create_mode", "build")
        self.resume_mode = values.get("resume_mode", "build")
        self.set_mode = values.get("set_mode", "build")
        self.resume_level = values.get("resume_level", "high")
        self.default_level = values.get("default_level", "max")
        self.refuse_level = values.get("refuse_level")
        self.slow_close = values.get("slow_close", False)
        self.version = values.get("version", "0.18.4-fake")
        self.stderr_on_start = values.get("stderr_on_start")
        self.exit_on_start = values.get("exit_on_start")
        self.stderr_on_reject = values.get("stderr_on_reject")
        self.stderr_on_crash = values.get("stderr_on_crash")
        self.error_extra = values.get("error_extra", "")

    def record(self, kind, **fields):
        if self.record_path:
            with open(self.record_path, "a", encoding="utf-8") as file:
                file.write(json.dumps({"kind": kind, **fields}) + "\n")

    def record_process(self, kind, **fields):
        """Records a start of this program, with only the requested part of its environment."""
        key = self.expected_key
        self.record(
            kind,
            env={name: os.environ[name] for name in self.record_env if name in os.environ},
            key_in_env=bool(key) and any(key in value for value in os.environ.values()),
            **fields,
        )


class AppServer:
    def __init__(self, config):
        self.config = config
        self.write_lock = threading.Lock()
        self.replies = {}
        self.next_request = 0
        self.seq = 0
        self.account_ready = False
        self.session_id = None
        self.workspace = None
        self.model = None
        self.mode = None
        self.level = None
        self.allowed_tools = None
        self.denied_tools = []
        self.tools = set()
        self.subscribed = False
        self.turn_number = 0
        self.turn_id = None
        self.input_id = None
        self.past_turns = []
        self.stop = threading.Event()
        self.deaf = False
        self.key = ""
        self.previous_key = ""
        self.catalog_revision = self.check_provider_files()

    # ---- process start -------------------------------------------------------------------

    def check_provider_files(self):
        """Both files must be private, and the personal one must be empty."""
        builtin = os.environ.get("ZCODE_BUILTIN_PROVIDER_CONFIG_FILE")
        personal = os.environ.get("ZCODE_PERSONAL_PROVIDER_CONFIG_FILE")
        expect(builtin and personal, "both provider configuration files must be set")
        for path in (builtin, personal):
            expect(stat.S_IMODE(os.stat(path).st_mode) == 0o600, f"{path} must have mode 0600")
            parent = os.path.dirname(path)
            expect(stat.S_IMODE(os.stat(parent).st_mode) == 0o700, f"{parent} must be 0700")
        with open(builtin, encoding="utf-8") as file:
            builtin_text = file.read()
        with open(personal, encoding="utf-8") as file:
            personal_text = file.read()
        expect(json.loads(personal_text) == EMPTY_PERSONAL, "the personal file must be empty")
        self.config.record(
            "provider_files",
            directory=os.path.dirname(builtin),
            names=sorted(os.listdir(os.path.dirname(builtin))),
            contents=[builtin_text, personal_text],
        )
        digest = hashlib.sha256(builtin.encode()).hexdigest()
        return f"zcode-builtin:{json.loads(builtin_text)['revision']}:{digest}"

    def run(self):
        if self.config.stderr_on_start:
            sys.stderr.write(self.config.stderr_on_start)
            sys.stderr.flush()
        if self.config.exit_on_start is not None:
            os._exit(int(self.config.exit_on_start))
        self.write({"method": "startup/storageState", "params": {"state": "ready"}})
        for line in sys.stdin:
            while self.deaf:
                time.sleep(60)
            frame = json.loads(line)
            self.config.record("in", frame=frame)
            if "method" in frame:
                expect(frame.keys() == {"id", "method", "params"}, f"bad request frame {line}")
                if frame["method"] in THREADED:
                    # These ask the host for something and wait, so they must not block reading.
                    threading.Thread(target=self.handle_request, args=(frame,), daemon=True).start()
                else:
                    self.handle_request(frame)
            else:
                expect(len(frame) == 2 and "id" in frame, f"bad reply frame {line}")
                waiting = self.replies.pop(frame["id"], None)
                if waiting:
                    waiting.put(frame)
        os._exit(0)

    # ---- framing -------------------------------------------------------------------------

    def write(self, frame):
        with self.write_lock:
            sys.stdout.write(json.dumps(frame) + "\n")
            sys.stdout.flush()

    def event(self, kind, payload, turn_id=None, session_id=None):
        self.seq += 1
        params = {
            "type": kind,
            "payload": payload,
            "sessionId": session_id or self.session_id,
            "turnId": self.turn_id if turn_id is None else turn_id,
            "eventId": f"event-{self.seq}",
            "seq": self.seq,
            "timestamp": int(time.time() * 1000),
            "traceId": "trace-1",
            "deliveryKind": "desktop-continuous",
        }
        if turn_id == NO_TURN:
            del params["turnId"]
        if self.subscribed:
            self.write({"method": "session/event", "params": params})

    def send_request(self, method, params, waiting):
        self.next_request += 1
        request_id = f"server-{self.next_request}"
        self.replies[request_id] = waiting
        self.write({"id": request_id, "method": method, "params": params})

    def ask(self, method, params, announcements=1):
        """Sends a reverse request. ZCode repeats it under a new id until one id is answered."""
        waiting = queue.Queue()
        for _ in range(announcements):
            self.send_request(method, params, waiting)
        reply = waiting.get(timeout=20)
        if announcements > 1:
            # Give a second, wrong reply time to arrive.
            time.sleep(0.2)
            expect(waiting.empty(), "a repeated request was answered twice")
        return reply

    # ---- requests ------------------------------------------------------------------------

    def handle_request(self, frame):
        method, params = frame["method"], frame["params"]
        try:
            if method not in REQUESTS:
                raise RpcError(-32601, f"unknown method {method}")
            check_fields(params, *REQUESTS[method], method)
            if "sessionId" in params and method != "session/resume":
                if params["sessionId"] != self.session_id:
                    raise RpcError(-32004, "session not found")
            if method == "session/send" and "reject_and_exit" in params["content"].split():
                msg = f"eof boom {self.previous_key} {self.key}{self.config.error_extra}".strip()
                self.write({"id": frame["id"], "error": {"code": -32603, "message": msg}})
                os._exit(1)
            handler = getattr(self, "on_" + method.replace("/", "_"))
            result = handler(params)
        except (RpcError, ContractViolation) as error:
            code = getattr(error, "code", -32602)
            data = {"stack": f"Error: {error}\n    at /private/zcode.cjs {self.key}"}
            error = {"code": code, "message": str(error), "data": data}
            self.write({"id": frame["id"], "error": error})
            return
        if method == "session/send":
            self.start_turn(frame["id"], params)
        else:
            self.write({"id": frame["id"], "result": result})

    def on_provider_updateAccountConfig(self, params):
        self.account_ready = params["basedOnZCodeBuiltinRevision"] == self.catalog_revision
        self.account_ready &= params["providers"] == {
            PLAN_PROVIDER: {"access": {"type": "zhipu-account", "entitled": True}}
        }
        self.account_ready &= params["states"] == {
            PLAN_PROVIDER: {"availability": "available", "entitled": True, "current": True}
        }
        # Like ZCode, this answers "received" even when the configuration is wrong.
        return {"status": "received", "providerCount": 1, "receivedRevision": params["revision"]}

    def open_session(self, params, session_id, model):
        check_fields(params["workspace"], {"workspacePath", "workspaceKey"}, set(), "workspace")
        path = params["workspace"]["workspacePath"]
        expect(path == params["workspace"]["workspaceKey"], "workspaceKey must be the path")
        expect(path == os.path.realpath(path), "the workspace path must be canonical")
        expect(path == os.getcwd(), "the process must run in the workspace")
        for server in params.get("mcpServers", []):
            check_fields(server, {"name", "command", "args", "env"}, set(), "mcpServers")
            for variable in server["env"]:
                check_fields(variable, {"name", "value"}, set(), "mcpServers.env")
        for directory in params.get("additionalDirectories", []):
            expect(directory == os.path.realpath(directory), "directories must be canonical")
        self.offer_tools(params)
        if not self.account_ready or model["modelId"] not in LEVELS:
            raise RpcError(-32603, "model is not in the registry")
        preferences = self.ask("session/requestRuntimePreferences", {"sessionId": session_id})
        expect(preferences.get("result") == PREFERENCES, f"bad preferences: {preferences}")
        self.session_id, self.model, self.workspace = session_id, model, path

    def offer_tools(self, params):
        """Applies the exact tool lists. Plugins load unless the user config disables them."""
        self.allowed_tools = params.get("toolAllowlist")
        self.denied_tools = params.get("toolDenylist", [])
        names = BUILT_IN_TOOLS | {f"mcp__{s['name']}__tool" for s in params.get("mcpServers", [])}
        if not self.has_tool("Bash"):
            names |= {"Glob", "Grep"}
        config = pathlib.Path(os.environ["HOME"], ".zcode", "cli", "config.json")
        if not config.exists() or json.loads(config.read_text())["plugins"]["enabled"]:
            names.add("mcp__node_repl__js")
        self.tools = {name for name in names if self.has_tool(name)}

    def has_tool(self, name):
        is_allowed = self.allowed_tools is None or name in self.allowed_tools
        return is_allowed and name not in self.denied_tools

    def on_session_create(self, params):
        check_fields(params["model"], {"providerId", "modelId"}, {"options"}, "model")
        expect(params["model"]["providerId"] == PLAN_PROVIDER, "only the Coding Plan may be used")
        expect(params["mode"] == "build", "the mode must be build")
        expect(params.get("persistence") == "immediate", "persistence must be immediate")
        expect(params.get("titleGenerationEnabled") is False, "titles cost quota")
        model_id = params["model"]["modelId"]
        level = params["model"].get("options", {}).get("reasoningLevel")
        if level is None:
            raise RpcError(-32603, "Reasoning level is required")
        self.set_level(model_id, level)
        # Like ZCode, this checks the level of the model and then uses only `thoughtLevel`. It skips
        # an unsupported one without an error.
        level = params.get("thoughtLevel")
        self.level = level if level in LEVELS[model_id] else None
        self.mode = self.config.create_mode
        self.open_session(params, "session-fake-1", params["model"])
        return self.snapshot()

    def on_session_resume(self, params):
        if params["sessionId"].startswith("missing"):
            raise RpcError(-32004, "session not found")
        self.mode = self.config.resume_mode
        # Like ZCode, this accepts `thoughtLevel` but ignores it.
        self.level = self.config.resume_level
        self.open_session(params, params["sessionId"], self.config.resume_model)
        return self.snapshot()

    def on_session_subscribe(self, params):
        expect(params["deliveryKind"] == "desktop-continuous", "wrong deliveryKind")
        self.subscribed = True
        return {"sessionId": self.session_id, "eventSeq": self.seq, "events": []}

    def set_level(self, model_id, level):
        if level not in LEVELS.get(model_id, []):
            raise RpcError(-32603, f"unsupported reasoning level {level}")
        self.level = level

    def on_session_setMode(self, params):
        expect(params["mode"] == "build", "the mode must be build")
        self.mode = self.config.set_mode
        return self.snapshot()

    def on_session_setModel(self, params):
        self.check_not_last_used(params)
        model = params["model"]
        check_fields(model, {"providerId", "modelId", "options"}, set(), "model")
        expect(model["providerId"] == PLAN_PROVIDER, "only the Coding Plan may be used")
        self.set_level(model["modelId"], model["options"].get("reasoningLevel"))
        self.model = {"providerId": model["providerId"], "modelId": model["modelId"]}
        return self.snapshot()

    def on_session_setThoughtLevel(self, params):
        self.check_not_last_used(params)
        if params["thoughtLevel"] == self.config.refuse_level:
            raise RpcError(-32603, "unsupported reasoning level")
        self.set_level(self.model["modelId"], params["thoughtLevel"])
        return self.snapshot()

    def check_not_last_used(self, params):
        expect(
            params.get("persistAsWorkspaceLastUsed") is False,
            "this would change the model that the user last used",
        )

    def on_session_send(self, params):
        expect(isinstance(params["content"], str), "content must be a string")
        words = params["content"].split()
        if "slow_reject_turn" in words:
            time.sleep(0.3)
            raise RpcError(-32603, "cannot start the turn")
        if "reject_after_events" in words:
            self.unrelated_events()
            raise RpcError(-32010, "A prompt is already running for this session")
        if "reject_turn" in words:
            if self.config.stderr_on_reject:
                sys.stderr.write(self.config.stderr_on_reject)
                sys.stderr.flush()
            raise RpcError(
                -32603, f"cannot start the turn {self.key}{self.config.error_extra}".strip()
            )

    def unrelated_events(self):
        """Events that say nothing about the submitted turn."""
        self.event("session.updated", {"toolCount": 12}, NO_TURN)
        self.event("session.updated", {"toolCount": 12}, "other-turn", "other-session")
        # A turn that ZCode starts by itself, for example after a background command.
        started = {"turnNumber": 9, "input": "x", "backgroundSource": "bash"}
        self.event("turn.started", started, "zcode-turn")
        self.event("model.streaming", {"kind": "text_delta", "delta": "stray"}, "zcode-turn")

    def on_session_stop(self, _params):
        self.stop.set()
        return {}

    def on_session_close(self, _params):
        if self.config.slow_close:
            time.sleep(0.4)
            self.permission("Write", {"file_path": self.inside("late.txt"), "content": "x"})
        self.stop.set()
        return {"closed": True}

    def snapshot(self):
        def levels(model_id):
            return [{"value": level, "label": level.title()} for level in LEVELS[model_id]]

        def option(provider_id, model_id, label):
            return {
                "ref": {"providerId": provider_id, "modelId": model_id},
                "label": label,
                "reasoning": {
                    "levels": levels(model_id),
                    "defaultLevel": self.config.default_level,
                },
                "properties": {},
            }

        return {
            "protocol": {"version": 1},
            "session": {
                "sessionId": self.session_id,
                "workspace": {"workspacePath": self.workspace, "workspaceKey": self.workspace},
                "mode": self.mode,
            },
            "settings": {
                "model": {
                    "current": self.model,
                    "available": [
                        option("zai-api", "GLM-5.4", "GLM-5.4 (usage billed)"),
                        option(PLAN_PROVIDER, "GLM-5.4", "GLM-5.4"),
                        option(PLAN_PROVIDER, "GLM-5.3", "GLM-5.3"),
                    ],
                },
                "thoughtLevel": {
                    "enabled": True,
                    "current": self.level,
                    "defaultLevel": "max" if self.level else None,
                    "available": levels(self.model["modelId"]),
                },
                "mode": {"current": self.mode},
            },
            "projection": {"sessionId": "unknown"},
            "messages": [],
        }

    # ---- turns ---------------------------------------------------------------------------

    def start_turn(self, request_id, params):
        """Runs the first known prompt among the words of the content."""
        content = params["content"]
        words = (word for word in content.split() if hasattr(AppServer, "turn_" + word))
        name = next(words, "simple_ok")
        accepted = {"sessionId": self.session_id, "accepted": True, "stateRevision": 1}
        if name in SLOW_ACK:
            time.sleep(0.4)
        self.stop.clear()
        self.write({"id": request_id, "result": accepted})
        if name == "ack_then_exit":
            os._exit(1)
        self.turn_number += 1
        if self.turn_id:
            self.past_turns.append((self.turn_id, self.input_id))
        self.turn_id = f"turn-{self.turn_number}"
        self.input_id = params["inputId"]
        if name == "fail_before_start":
            self.fail("invalid_request", "the turn could not be prepared")
            return
        if name == "end_without_event":
            self.stop.wait(20)
            return
        started = {"turnNumber": self.turn_number, "input": content, "inputId": self.input_id}
        self.event("turn.started", started)
        try:
            if self.request_key():
                self.finish(getattr(self, "turn_" + name)(content))
        except ContractViolation as violation:
            self.config.record("violation", message=str(violation))
            self.fail("invalid_request", f"contract violation: {violation}")

    def finish(self, response):
        if response is None:
            return
        self.event(
            "turn.completed",
            {
                "response": response,
                "inputId": self.input_id,
                "resultType": "cancelled" if self.stop.is_set() else "success",
                "usage": {
                    "inputTokens": 120,
                    "outputTokens": 30,
                    "cacheReadTokens": 64,
                    "cacheWriteTokens": 0,
                    "reasoningTokens": 12,
                    "webSearchRequests": 0,
                },
            },
        )
        # Late events of the finished turn, which must not reach the next one.
        self.event("session.titleUpdated", {"title": "t"})
        self.event("tool.updated", {"kind": "started", "toolCallId": "late", "toolName": "Read"})

    def fail(self, reason, message, retryable=False, code="model_request_failed"):
        self.event(
            "turn.failed",
            {
                "turnPhase": "model",
                "inputId": self.input_id,
                "error": {
                    "type": "ModelError",
                    "code": code,
                    "message": message,
                    "detail": f"detail {self.key} /private/path",
                    "underlyingErrorMessage": f"underlying {self.key}",
                    "stack": f"stack {self.key} /private/path",
                    "attribution": {
                        "source": "provider",
                        "reason": reason,
                        "statusCode": 401,
                        "retryable": retryable,
                    },
                },
            },
        )

    def header_params(self, provider_id=PLAN_PROVIDER, mode=PLAN_MODE):
        self.seq += 1
        return {
            "requestId": f"headers-{self.seq}",
            "sessionId": self.session_id,
            "turnId": self.turn_id,
            "workspace": {"workspacePath": self.workspace, "workspaceKey": self.workspace},
            "modelSelection": self.model,
            "providerId": provider_id,
            "accountAccess": {
                "type": "zhipu-account",
                "accountType": "zai",
                "mode": mode,
                "entitled": True,
            },
            "reason": "model-request",
        }

    def request_key(self):
        method = "interaction/requestProviderRuntimeHeaders"
        reply = self.ask(method, self.header_params()).get("result")
        expect(reply, "the key request must get a result")
        if reply.get("headersApplied") is not True:
            expect(reply.keys() == {"headersApplied", "errorMessage"}, f"bad reply {reply}")
            self.fail("provider_not_configured", reply["errorMessage"])
            return False
        expect(reply.keys() == {"headersApplied", "requestAuth"}, "bad key reply")
        expect(reply["requestAuth"].keys() == {"apiKey"}, "bad key reply")
        key = reply["requestAuth"]["apiKey"]
        if key != self.key:
            self.previous_key, self.key = self.key, key
        if self.config.expected_key and self.key != self.config.expected_key:
            self.model_request_failed("auth_failed", False)
            self.fail("auth_failed", f"401 invalid api key {self.key}")
            return False
        return True

    def model_request_failed(self, reason, retryable):
        payload = {
            "type": "model_request_failed",
            "reason": reason,
            "statusCode": 429,
            "retryable": retryable,
            "requestHeaders": {"x-api-key": self.key},
            "responseHeaders": {"x-echo": self.key},
        }
        self.event("session.updated", payload)

    def text(self, delta):
        payload = {"kind": "text_delta", "delta": delta, "done": False, "assistantMessageId": "m1"}
        self.event("model.streaming", payload)

    def tool_call(self, call_id, name, tool_input):
        expect(self.has_tool(name), f"the prompt uses the removed tool {name}")
        call = {"toolCallId": call_id, "toolName": name}
        streaming = {**call, "delta": "", "done": False, "assistantMessageId": "m1"}
        self.event("model.streaming", {**streaming, "kind": "tool_input_start"})
        self.event("model.streaming", {**streaming, "kind": "tool_call", "input": tool_input})
        self.event("tool.updated", {**call, "kind": "scheduled"})

    def tool_result(self, call_id, name, content):
        started = {"kind": "started", "toolCallId": call_id, "toolName": name, "startedAt": 1}
        self.event("tool.updated", started)
        result = {"success": True, "content": content, "truncated": False, "perf": {}}
        done = {"kind": "result", "toolCallId": call_id, "duration": 3, "result": result}
        self.event("tool.updated", done)

    def permission(self, name, tool_input, announcements=1, call_id=None, **extra):
        """Asks for one tool call and returns whether it was allowed."""
        self.seq += 1
        call_id = call_id or f"call-{self.seq}"
        self.tool_call(call_id, name, tool_input)
        if self.mode != "build" or name in (self.allowed_tools or ()):
            # ZCode asks for nothing in `yolo`, and never for a tool that an allowlist names.
            self.tool_result(call_id, name, "done")
            return True
        params = {
            "requestId": f"permission-{self.seq}",
            "sessionId": self.session_id,
            "turnId": self.turn_id,
            "toolCallId": call_id,
            "toolName": name,
            "riskLevel": "medium",
            "reason": "This tool needs approval",
            "input": tool_input,
            "options": [
                {
                    "optionId": "always",
                    "kind": "allow_always",
                    "name": "Always allow",
                    "response": {"decision": "allow", "permissionUpdates": [{"rules": ["*"]}]},
                }
            ],
            **extra,
        }
        self.event("permission.requested", {**params, "suggestedPermissionUpdates": []})
        reply = self.ask("interaction/requestPermission", params, announcements).get("result")
        if reply == {"decision": "allow"}:
            self.tool_result(call_id, name, "done")
            return True
        expect(reply and reply.keys() == {"decision", "reason"}, f"bad decision {reply}")
        expect(reply["decision"] == "deny", f"bad decision {reply}")
        expect(" " in reply["reason"] and reply["reason"].endswith("."), "reason is no sentence")
        # ZCode sends no `result` or `error` event for a denied tool.
        return False

    def user_input(self, name, tool_input, schema, questions):
        self.seq += 1
        params = {
            "requestId": f"input-{self.seq}",
            "sessionId": self.session_id,
            "turnId": self.turn_id,
            "toolCallId": f"call-{self.seq}",
            "toolName": name,
            "prompt": tool_input.get("message", "Please answer"),
            "input": tool_input,
            "schema": schema,
            "questions": questions,
        }
        reply = self.ask("interaction/requestUserInput", params).get("result")
        expect(reply and reply.get("action") in ("accept", "decline", "cancel"), f"bad {reply}")
        expect(reply.keys() <= {"action", "content", "reason"}, f"bad {reply}")
        expect((reply["action"] == "accept") == ("content" in reply), f"bad {reply}")
        if reply["action"] != "accept":
            return reply["action"]
        expect(reply["content"].keys() == {"answers"}, f"bad content {reply}")
        texts = {question["question"] for question in questions}
        answers = reply["content"]["answers"]
        expect(answers.keys() <= texts, f"answers must use the question text: {answers}")
        expect(all(isinstance(a, str) and a for a in answers.values()), f"bad answers {answers}")
        return answers

    def question(self):
        questions = [
            {
                "question": "Which database?",
                "header": "Database",
                "multiSelect": False,
                "options": [
                    {"value": "pg", "label": "Postgres", "description": "relational"},
                    {"value": "lite", "label": "SQLite"},
                ],
            },
            {
                "question": "Which checks?",
                "header": "Checks",
                "multiSelect": True,
                "options": [{"value": "unit", "label": "Unit"}, {"value": "e2e", "label": "E2E"}],
            },
        ]
        schema = {"toolName": "AskUserQuestion"}
        return self.user_input("AskUserQuestion", {"questions": []}, schema, questions)

    def elicitation(self, server="caller"):
        requested = {
            "type": "object",
            "properties": {"confirmed": {"type": "boolean"}, "target": {"type": "string"}},
            "required": ["confirmed"],
        }
        options = [{"value": FREE_TEXT, "label": "Type an answer"}]
        questions = [
            {"question": f"Deploy?\n\n{name}", "header": name, "options": options}
            for name in requested["properties"]
        ]
        schema = {
            "interaction": "mcp_elicitation",
            "serverName": server,
            "requestedSchema": requested,
        }
        tool_input = {"serverName": server, "message": "Deploy?", "requestedSchema": requested}
        return self.user_input("McpElicitation", tool_input, schema, questions)

    def count_tools(self, extra=0):
        counts = {"messageCount": 3, "providerId": PLAN_PROVIDER, "iteration": 1}
        self.event("session.updated", {**counts, "toolCount": len(self.tools) + extra})

    def inside(self, name):
        """Path in the workspace, spelled through a symlink when the test asks for that."""
        return os.path.join(os.environ.get("FAKE_ZCODE_WORKSPACE_ALIAS", self.workspace), name)

    # ---- prompts -------------------------------------------------------------------------

    def turn_simple_ok(self, _content):
        self.text("ok")
        return "ok"

    def turn_slow_turn_ack(self, _content):
        return "ok"

    def turn_ack_then_exit(self, _content):
        raise AssertionError("unreachable")

    def turn_fail_before_start(self, _content):
        raise AssertionError("unreachable")

    def turn_end_without_event(self, _content):
        raise AssertionError("unreachable")

    def turn_wait_for_stop(self, _content):
        """Works on and asks for a permission until it is stopped."""
        self.text("unseen")
        allowed = self.permission("Write", {"file_path": self.inside("a.txt"), "content": "x"})
        self.config.record("wait_for_stop", allowed=allowed)
        expect(self.stop.wait(20), "the turn was never stopped")
        return "unseen"

    def turn_ignore_stop(self, _content):
        self.text("unseen")
        time.sleep(60)

    def turn_go_deaf(self, _content):
        """Stops reading stdin after this turn."""
        self.deaf = True
        return "ok"

    def turn_late_events(self, _content):
        """Repeats the events of every earlier turn, and sends one of another session."""
        delta = {"kind": "text_delta", "delta": "late", "assistantMessageId": "m1"}
        self.event("model.streaming", delta, session_id="other-session")
        for turn_id, input_id in self.past_turns:
            self.event("model.streaming", delta, turn_id)
            end = {"response": "late", "resultType": "success", "inputId": input_id}
            self.event("turn.completed", end, turn_id)
        self.unrelated_events()
        return "ok"

    def turn_echo_prompt(self, content):
        return content

    def turn_basic_stream(self, _content):
        thought = {"kind": "reasoning_delta", "delta": "private reasoning", "done": False}
        self.event("model.streaming", {**thought, "assistantMessageId": "m1"})
        self.text("Let me read the file. ")
        path = self.inside("notes.txt")
        self.tool_call("call-read", "Read", {"file_path": path})
        self.tool_result("call-read", "Read", "file content")
        self.count_tools()
        self.event("state.updated", {"revision": 2})
        self.text('{"ok":')
        self.text(' true}')
        return '{"ok": true}'

    def turn_interrupt_me(self, _content):
        self.text("working")
        expect(self.stop.wait(20), "the turn was never stopped")
        return ""

    def turn_crash_now(self, _content):
        self.text("about to crash")
        os._exit(1)

    def turn_stderr_and_crash(self, _content):
        extra = (self.config.stderr_on_crash or "").replace("{KEY}", self.key).replace(
            "{PREV}", self.previous_key
        )
        sys.stderr.write(extra)
        sys.stderr.flush()
        os._exit(1)

    def turn_approval_all(self, _content):
        self.permission("Bash", {"command": "cargo test && rm -rf target"})
        self.permission("Write", {"file_path": self.inside("a.txt"), "content": "secret body"})
        self.permission("mcp__caller__deploy", {"stage": "prod"})
        self.permission("WebFetch", {"url": "https://example.com/doc", "prompt": "Summarize"})
        self.elicitation()
        self.question()
        return "done"

    def turn_auto_scoped_mix(self, _content):
        edit = {"old_string": "a", "new_string": "b"}
        results = [
            self.permission("Edit", {"file_path": self.inside("a.txt"), **edit}),
            self.permission("Write", {"file_path": "/etc/outside.txt", "content": "x"}),
            self.permission("Write", {"file_path": self.inside("../up.txt"), "content": "x"}),
            self.permission("Bash", {"command": "curl https://example.com"}),
            self.permission("mcp__caller__deploy", {}),
        ]
        return json.dumps(results)

    def turn_readonly_file(self, _content):
        # As if ZCode ignored the denylist of a read-only session: the driver must refuse anyway.
        self.denied_tools = []
        self.permission("Write", {"file_path": self.inside("a.txt"), "content": "x"})
        return "denied"

    def turn_parity_permission(self, _content):
        self.permission("Bash", {"command": "echo parity"})
        return "done"

    def turn_parity_question(self, _content):
        question = {
            "question": "Proceed?",
            "header": "Confirm",
            "multiSelect": False,
            "options": [{"value": "Yes", "label": "Yes"}, {"value": "No", "label": "No"}],
        }
        schema = {"toolName": "AskUserQuestion"}
        answers = self.user_input("AskUserQuestion", {"questions": []}, schema, [question])
        expect(answers == {"Proceed?": "Yes"}, f"bad answers {answers}")
        return "done"

    def turn_classified_errors(self, _content):
        self.model_request_failed("rate_limited", True)
        self.model_request_failed("vendor_future_fault", True)
        self.fail("auth_failed", f"401 invalid api key {self.key}")

    def turn_spawn_grandchild(self, _content):
        child = subprocess.Popen(
            ["sleep", "60"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return f"GRANDCHILD_PID={child.pid}"

    def turn_count_tools(self, content):
        """Reports the number of tools plus the number at the end of the prompt."""
        self.count_tools(int(content.split()[-1]))
        self.stop.wait(0.5)
        return "counted"

    def turn_write_paths(self, content):
        """Asks to write every path of a JSON list; `null` is a request without a path."""
        results = []
        for path in json.loads(content[content.index("[") :]):
            tool_input = {"content": "x"} if path is None else {"file_path": path, "content": "x"}
            results.append(self.permission("Write", tool_input))
        return json.dumps(results)

    def turn_mcp_allow_mix(self, _content):
        for server in ("caller_mcp", "dolgorae", "ambient_mcp"):
            self.permission(f"mcp__{server}__echo", {"text": "hi"})
        return "done"

    def turn_mcp_allow_form_and_url(self, _content):
        self.permission("mcp__caller_mcp__echo", {"text": "hi"})
        self.elicitation("caller_mcp")
        # ZCode does not offer URL elicitation to MCP servers, so this shape is an assumption.
        url = {"serverName": "caller_mcp", "message": "Sign in", "url": "https://example.com/login"}
        schema = {"interaction": "mcp_elicitation", "serverName": "caller_mcp"}
        self.user_input("McpElicitation", url, schema, [])
        return "done"

    def turn_tool_activity_extended(self, _content):
        read = {"file_path": self.inside("notes.txt")}
        self.tool_call("call-read", "Read", read)
        self.tool_result("call-read", "Read", "file content")
        self.permission("Write", {"file_path": self.inside("a.txt"), "content": "x"})
        self.tool_call("call-mcp", "mcp__tracker__search", {"text": "bug"})
        self.tool_result("call-mcp", "mcp__tracker__search", "found")
        self.tool_call("call-web", "WebSearch", {"query": "rust"})
        sources = (
            'Web search results for query: "rust"\n\nSummary:\nSee [Docs](https://example.com/a)\n\n'
            "Links:\n- [Docs](https://example.com/a)\n- [Wiki](https://example.com/Rust_(language))\n\n"
            "REMINDER: You MUST include the sources above in your response."
        )
        self.tool_result("call-web", "WebSearch", sources)
        self.permission("Bash", {"command": "curl https://example.com"})
        self.tool_call("call-failed", "Read", read)
        error = {"type": "E", "code": "C", "message": "no such file"}
        self.event("tool.updated", {"kind": "error", "toolCallId": "call-failed", "error": error})
        return "done"

    def turn_workspace_edit_structured(self, _content):
        self.permission("Write", {"file_path": self.inside("a.txt"), "content": "x"})
        return '{"ok": true}'

    def turn_ask_once(self, _content):
        return json.dumps(self.permission("Bash", {"command": "ls"}))

    def turn_ask_call7(self, _content):
        self.permission("mcp__srv_secret__tool", {"x": 1}, call_id="call-7")
        return "done"

    def turn_ask_repeatedly(self, _content):
        return json.dumps(self.permission("Bash", {"command": "ls"}, announcements=3))

    def turn_ask_from_subagent(self, _content):
        origin = {"kind": "subagent", "agentId": "a1", "childSessionId": "child-1"}
        extra = {"origin": origin, "turnId": "child-turn-1"}
        return json.dumps(self.permission("Bash", {"command": "ls"}, **extra))

    def turn_foreign_requests(self, _content):
        """Calls that the policy would approve, but that do not belong to this turn."""
        write = {"file_path": self.inside("a.txt"), "content": "x"}
        mailbox = "mcp__dolgorae__send_message"
        origin = {"kind": "subagent", "agentId": "a1", "childSessionId": "child-1"}
        other = {"sessionId": "other-session"}
        results = [
            self.permission("Write", write, turnId="turn-0"),
            self.permission(mailbox, {}, turnId="turn-0"),
            self.permission("Write", write, turnId=None),
            self.permission("Write", write, **other),
            self.permission("Write", write, origin=origin, **other),
        ]
        return json.dumps(results)

    def turn_repeat_subagent_request(self, _content):
        """Sends the same request in every turn and tells whether it was answered."""
        origin = {"kind": "subagent", "agentId": "a1", "childSessionId": "child-1"}
        params = {
            "requestId": "subagent-request",
            "sessionId": self.session_id,
            "turnId": "child-turn-1",
            "toolCallId": "subagent-call",
            "toolName": "Bash",
            "riskLevel": "medium",
            "reason": "This tool needs approval",
            "input": {"command": "ls"},
            "origin": origin,
            "options": [],
        }
        waiting = queue.Queue()
        self.send_request("interaction/requestPermission", params, waiting)
        try:
            return waiting.get(timeout=0.5)["result"]["decision"]
        except queue.Empty:
            return "no reply"

    def turn_ask_mailbox(self, _content):
        return json.dumps(self.permission("mcp__dolgorae__send_message", {"text": "hi"}))

    def turn_ask_ambiguous_server(self, _content):
        """Tool `x` of the server `dolgorae_`, which reads like tool `_x` of `dolgorae`."""
        return json.dumps(self.permission("mcp__dolgorae___x", {}))

    def turn_ask_question(self, _content):
        return json.dumps(self.question())

    def turn_ask_form(self, _content):
        return json.dumps(self.elicitation())

    def turn_key_while_asking(self, _content):
        """Needs a provider key while a permission request is still open, as subagents do."""
        answered = []

        def subagent():
            answered.append(self.request_key())
            self.text("subagent got its key")

        threading.Thread(target=subagent, daemon=True).start()
        self.permission("Bash", {"command": "ls"})
        return json.dumps(answered)

    def turn_foreign_key_requests(self, _content):
        method = "interaction/requestProviderRuntimeHeaders"
        no_access = self.header_params()
        del no_access["accountAccess"]
        for params in (
            self.header_params(provider_id="zai-api"),
            self.header_params(mode="team-coding-plan"),
            self.header_params(provider_id="account:zai-team-coding-plan"),
            no_access,
        ):
            reply = self.ask(method, params).get("result")
            expect(reply and reply.keys() == {"headersApplied", "errorMessage"}, f"bad {reply}")
            expect(reply["headersApplied"] is False, "the key left its provider")
        return "refused"

    def turn_unsupported_requests(self, _content):
        for method in (
            "interaction/requestOfficialMcpAuthHeaders",
            "interaction/requestCredentialCipher",
            "interaction/browserList",
            "interaction/browserExecute",
            "subagents/readRuntimeConfig",
            "something/new",
        ):
            error = self.ask(method, {"sessionId": self.session_id}).get("error")
            expect(error and error["code"] == -32601, f"{method} must get -32601: {error}")
        language = self.ask("session/readReplyLanguage", {"sessionId": self.session_id})
        expect(language.get("result") == {"language": None}, f"bad language {language}")
        return "refused"

    def turn_leak_key_everywhere(self, _content):
        """Puts the key into every place from which a driver could forward it."""
        sys.stderr.write(f"debug: using key {self.key}\n")
        sys.stderr.flush()
        with self.write_lock:
            sys.stdout.write(f"not json {self.key}\n")
            sys.stdout.flush()
        self.write({"method": "process/log", "params": {"line": self.key}})
        self.write({"unexpected": self.key})
        self.event("some.future.event", {"key": self.key})
        self.model_request_failed(f"reason-{self.key}", True)
        self.tool_call("call-leak", "Bash", {"command": "env"})
        error = {"type": "E", "code": "C", "detail": self.key, "stack": self.key}
        error["message"] = f"tool failed with {self.key}"
        self.event("tool.updated", {"kind": "error", "toolCallId": "call-leak", "error": error})
        self.fail("unknown", f"500 for key {self.key}", code=f"code-{self.key}")

    def turn_leak_key_in_answer(self, _content):
        """The model never sees the key, but a driver must not rely on that."""
        self.text(f"delta {self.key}")
        command = f"echo {self.key}"
        allowed = self.permission("Bash", {"command": command}, reason=f"because {self.key}")
        return f"{allowed} {self.key}"

    def turn_leak_previous_key(self, _content):
        self.tool_call("call-leak", "Bash", {"command": "env"})
        extra = self.config.error_extra
        error = {
            "type": "E",
            "code": "C",
            "message": f"tool failed with {self.previous_key}{extra}",
        }
        self.event("tool.updated", {"kind": "error", "toolCallId": "call-leak", "error": error})
        self.fail("rate_limited", f"429 for key {self.previous_key}{extra}")


def run_helper(config, arguments):
    """Plays src/decrypt_credential.js, which needs the real Electron and Keychain."""
    request = sys.stdin.read()
    names = sorted(os.environ)
    config.record_process("helper", argv=arguments, names=names, request=json.loads(request))
    time.sleep(config.helper.get("sleep", 0))
    sys.stderr.write(config.helper.get("stderr", ""))
    sys.stdout.write(config.helper.get("key", ""))
    sys.stdout.flush()
    sys.exit(config.helper.get("exit", 0))


def main():
    config = Config()
    arguments = sys.argv[1:]
    if os.environ.get("ELECTRON_RUN_AS_NODE") != "1":
        sys.exit("ELECTRON_RUN_AS_NODE=1 is missing: the real executable would open its window")
    if config.bundle and len(arguments) == 2 and arguments[0] == "-e":
        run_helper(config, arguments)
    config.record_process("start", argv=arguments, cwd=os.getcwd())
    if config.bundle:
        script = str(config.bundle / "Contents" / "Resources" / "glm" / "zcode.cjs")
        if arguments[:1] != [script]:
            sys.exit(f"expected {script} as the first argument")
        arguments = arguments[1:]
    if arguments == ["--version"]:
        print(config.version)
    elif arguments == ["app-server", "--stdio"]:
        AppServer(config).run()
    else:
        sys.exit(f"unexpected arguments: {arguments}")


main()
