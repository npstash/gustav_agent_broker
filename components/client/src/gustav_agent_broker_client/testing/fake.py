"""The verified fake of the broker API, for the tests of the client library and of each client.

It runs on 127.0.0.1 with HTTP. The contract suite of the broker API runs against this fake.
"""
from __future__ import annotations

import asyncio
import base64
import socket
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field

from aiohttp import web
from aiohttp.typedefs import Handler

from .. import messages, sse
from ..jsontypes import JsonObject, JsonValue

USERNAME = "broker-user"
PASSWORD = "broker-test-password"
CREATED_AT = "2026-11-16T10:00:00Z"
CLOSE = b""   # an item of a stream queue: close the stream


def error(status: int, code: str, text: str) -> web.Response:
    return web.json_response(messages.error_body(code, text), status=status)


def workspace_name(workspace: str) -> str | None:
    """The folder of a workspace below the user root: ``/x``, ``./x`` and ``x`` give ``x``. None for another path.

    The rules of the broker: one folder, no first ``.``, no control character, nothing that is removed or trimmed.
    """
    name = workspace[2:] if workspace.startswith("./") else workspace.removeprefix("/")
    if not name or "/" in name or name.startswith(".") or any(ord(c) < 32 or ord(c) == 127 for c in name):
        return None
    return name


@dataclass
class Request:
    method: str
    path: str
    query: dict[str, str]
    body: JsonValue
    authorization: str | None


@dataclass
class FakeBroker:
    """The state of the fake broker. The tests change it and read it."""
    agents: dict[str, str] = field(default_factory=lambda: {"claude": "running", "opencode": "exited"})
    config: dict[str, dict[str, JsonValue]] = field(default_factory=lambda: {
        "claude": {"claude.model": "opus", "log.level": "INFO"}})
    # Session ID -> id, agent, client, user, state, tools, and the ID of the current chat in "chat".
    sessions: dict[str, JsonObject] = field(default_factory=dict)
    # Chat ID -> the Chat without the field session: the fake finds the session of a chat in ``sessions``.
    chats: dict[str, JsonObject] = field(default_factory=dict)
    instructions: dict[str, str] = field(default_factory=dict)      # session ID -> the instructions of the client
    # (user ID, folder). The fake has one set for all agents.
    workspaces: set[tuple[str, str]] = field(default_factory=lambda: {("user-1", "x")})
    # The models and the efforts of each agent; another value gives 400 invalid_setting. The first model is the default.
    models: list[str] = field(default_factory=lambda: ["opus", "sonnet"])
    efforts: list[str] = field(default_factory=lambda: ["low", "medium", "high"])
    default_effort: str = "medium"
    # True: the agents confirm no deletion. The broker stores each deletion and answers 202.
    hold_deletions: bool = False
    # The open deletions: the ID -> the Deletion.
    deletions: dict[int, JsonObject] = field(default_factory=dict)
    # Tool names that no session can have, and chats that no session can select: 400 unsupported_tools.
    unsupported_tools: set[str] = field(default_factory=set)
    unsupported_chats: set[str] = field(default_factory=set)
    # The ID of the last command of each session: the same ID again gives duplicate.
    last_command: dict[str, str] = field(default_factory=dict)
    requests: list[Request] = field(default_factory=list)
    # A forced error answer for the next request that is not a stream: (status, error value).
    fail_next: tuple[int, str] | None = None
    # A forced raw answer for the next request that is not a stream: (status, body).
    raw_next: tuple[int, bytes] | None = None
    # A forced status for each connect of a session stream, e.g. 503.
    stream_status: int | None = None
    # With stream_status: send the header of the answer and no body.
    stream_hang: bool = False
    # A comment line on each stream after this time with no data. None: no heartbeat.
    heartbeat_interval: float | None = None
    # A wait before each answer that is not a stream, in seconds.
    delay: float = 0
    # Called with the session ID and the body of each accepted command, e.g. to play the events of an agent.
    on_command: Callable[[str, JsonObject], None] | None = None
    stream_connects: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    broker_connects: int = 0
    _streams: dict[str, list[asyncio.Queue[bytes]]] = field(default_factory=lambda: defaultdict(list))
    _broker_streams: list[asyncio.Queue[bytes]] = field(default_factory=list)
    _runner: web.AppRunner | None = None
    _next_id: int = 0
    port: int = 0

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def start(self) -> None:
        app = web.Application(middlewares=[self._middleware])
        app.add_routes([
            web.get("/agents", self._agents),
            web.post("/agents/{agent}/{action:start|stop|restart}", self._control),
            web.get("/agents/{agent}/config", self._config_all),
            web.get("/agents/{agent}/config/{key}", self._config_get),
            web.put("/agents/{agent}/config/{key}", self._config_set),
            web.get("/events", self._broker_events),
            web.get("/agents/{agent}/models", self._models),
            web.get("/agents/{agent}/efforts", self._efforts),
            web.put("/agents/{agent}/sessions/{id}/settings", self._settings),
            web.post("/agents/{agent}/sessions/{id}/chat", self._select),
            web.get("/agents/{agent}/chats", self._chats),
            web.delete("/agents/{agent}/chats/{chat}", self._delete_chat),
            web.get("/agents/{agent}/workspaces", self._workspaces),
            web.delete("/agents/{agent}/users/{user_id}", self._delete_user),
            web.get("/deletions", self._deletions),
            web.delete("/deletions/{id}", self._drop_deletion),
            web.post("/agents/{agent}/sessions", self._create),
            web.get("/agents/{agent}/sessions", self._list),
            web.get("/agents/{agent}/sessions/{id}", self._get),
            web.delete("/agents/{agent}/sessions/{id}", self._delete),
            web.get("/agents/{agent}/sessions/{id}/events", self._session_events),
            web.post("/agents/{agent}/sessions/{id}/commands", self._command),
            web.post("/agents/{agent}/sessions/{id}/interrupt", self._interrupt),
        ])
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        self._runner = web.AppRunner(app, handler_cancellation=True, shutdown_timeout=0.5)
        await self._runner.setup()
        await web.SockSite(self._runner, sock).start()

    async def stop(self) -> None:
        self.close_all_streams()
        if self._runner is not None:
            await self._runner.cleanup()

    # --- Control of the streams by a test ------------------------------------------

    def add_chat(self, agent: str, user_id: str = "user-1", workspace: str = "x", model: str = "opus",
                 effort: str = "medium") -> str:
        """Add a chat that no session has. Give its ID."""
        self._next_id += 1
        chat_id = f"chat_{self._next_id}"
        self.workspaces.add((user_id, workspace))
        self.chats[chat_id] = {
            "id": chat_id, "agent": agent, "user_id": user_id, "workspace": workspace,
            "workspace_path": f"/work/{user_id}/{workspace}", "model": model, "effort": effort, "title": None,
            "created_at": CREATED_AT, "last_modified": CREATED_AT}
        return chat_id

    def add_session(self, agent: str, client: str = "client-1", user_id: str = "user-1", workspace: str = "x",
                    state: str = "idle", model: str = "opus", effort: str = "medium",
                    tools: JsonObject | None = None, chat: str | None = None) -> str:
        """Add a session with a new chat, or with the chat ``chat``. Give its ID."""
        chat_id = chat if chat is not None else self.add_chat(agent=agent, user_id=user_id, workspace=workspace, model=model,
                                                              effort=effort)
        self._next_id += 1
        session_id = f"ses_{self._next_id}"
        self.sessions[session_id] = {"id": session_id, "agent": agent, "client": client, "user_id": user_id,
                                     "state": state, "tools": tools if tools is not None else {"allow": None, "deny": []},
                                     "chat": chat_id}
        return session_id

    def change_chat(self, session_id: str, chat_id: str) -> None:
        """Make a chat the current chat of a session and send the event ``chat``, e.g. to play ``/clear``."""
        session = self.sessions[session_id]
        session["chat"] = chat_id
        self.push(session_id=session_id, event="chat", body={"agent": session["agent"], "session": session_id,
                                                             "chat": self.chat_body(chat_id=chat_id)})

    def _settings_error(self, body: JsonObject) -> web.Response | None:
        """400 invalid_setting for a model or an effort that the fake does not have."""
        if ("model" in body and body["model"] not in self.models) or (
                "effort" in body and body["effort"] not in self.efforts):
            return error(400, "invalid_setting", "unknown model or effort")
        return None

    def _tools_error(self, tools: JsonValue, chat_id: str | None) -> web.Response | None:
        """400 unsupported_tools for a policy with a tool of ``unsupported_tools``, or a chat of ``unsupported_chats``."""
        names: list[JsonValue] = []
        if isinstance(tools, dict):
            for key in ("allow", "deny"):
                value = tools.get(key)
                names += value if isinstance(value, list) else []
        if any(name in self.unsupported_tools for name in names) or chat_id in self.unsupported_chats:
            return error(400, "unsupported_tools", "the tool policy cannot be applied")
        return None

    def owner(self, chat_id: str) -> str | None:
        """The ID of the session that has the chat as its current chat, or None."""
        return next((sid for sid, session in self.sessions.items() if session["chat"] == chat_id), None)

    def chat_body(self, chat_id: str) -> JsonObject:
        return messages.validate("Chat", {**self.chats[chat_id], "session": self.owner(chat_id=chat_id)})

    def session_body(self, session_id: str) -> JsonObject:
        session = self.sessions[session_id]
        return messages.validate("Session", {**session, "chat": self.chat_body(chat_id=str(session["chat"]))})

    def open_streams(self, session_id: str) -> int:
        return len(self._streams[session_id])

    def push(self, session_id: str, event: str, body: JsonObject) -> None:
        """Send an event to each open stream of the session. Check the event first."""
        self.push_raw(session_id, sse.encode(event, messages.validate_event(event, body)))

    def push_raw(self, session_id: str, data: bytes) -> None:
        for queue in self._streams[session_id]:
            queue.put_nowait(data)

    def push_broker(self, event: str, body: JsonObject) -> None:
        for queue in self._broker_streams:
            queue.put_nowait(sse.encode(event, messages.validate_event(event, body)))

    def close_streams(self, session_id: str) -> None:
        for queue in self._streams[session_id]:
            queue.put_nowait(CLOSE)

    def close_all_streams(self) -> None:
        for queues in [*self._streams.values(), self._broker_streams]:
            for queue in queues:
                queue.put_nowait(CLOSE)

    # --- The API ------------------------------------------------------------------

    @web.middleware
    async def _middleware(self, request: web.Request,
                          handler: Handler) -> web.StreamResponse:
        text = await request.text()
        body: JsonValue = await request.json() if text else None
        authorization = request.headers.get("Authorization")
        self.requests.append(Request(request.method, request.path, dict(request.query), body, authorization))
        expected = "Basic " + base64.b64encode(f"{USERNAME}:{PASSWORD}".encode()).decode("ascii")
        if authorization != expected:
            return error(401, "unauthorized", "the login is not correct")
        if self.fail_next is not None and not request.path.endswith("/events"):
            status, code = self.fail_next
            self.fail_next = None
            return error(status, code, "forced by the test")
        if self.raw_next is not None and not request.path.endswith("/events"):
            status, raw = self.raw_next
            self.raw_next = None
            return web.Response(status=status, body=raw, content_type="application/json")
        if self.delay and not request.path.endswith("/events"):
            await asyncio.sleep(self.delay)
        agent = request.match_info.get("agent")
        if agent is not None and agent not in self.agents:
            return error(404, "not_found", f"no agent {agent}")
        return await handler(request)

    async def _agents(self, request: web.Request) -> web.Response:
        agents: list[JsonValue] = [
            {"name": name, "provider": "opencode" if name == "opencode" else "agent_api", "container_state": state,
             "agent_state": "ok" if state == "running" else "unreachable", "version": "1.0"}
            for name, state in self.agents.items()]
        return web.json_response(messages.validate("AgentList", {"agents": agents}))

    async def _control(self, request: web.Request) -> web.Response:
        agent = request.match_info["agent"]
        action = request.match_info["action"]
        self.agents[agent] = "exited" if action == "stop" else "running"
        if action in ("stop", "restart"):
            for session_id, session in self.sessions.items():
                if session["agent"] == agent:
                    self.close_streams(session_id)
        return web.json_response(
            messages.validate("AgentResult", {"agent": agent, "container_state": self.agents[agent]}))

    async def _config_all(self, request: web.Request) -> web.Response:
        values: list[JsonValue] = [
            {"key": k, "value": v} for k, v in self.config.get(request.match_info["agent"], {}).items()]
        return web.json_response(messages.validate("ConfigValues", {"values": values}))

    async def _config_get(self, request: web.Request) -> web.Response:
        values = self.config.get(request.match_info["agent"], {})
        key = request.match_info["key"]
        if key not in values:
            return error(404, "not_found", f"no key {key}")
        return web.json_response(messages.validate("ConfigValue", {"key": key, "value": values[key]}))

    async def _config_set(self, request: web.Request) -> web.Response:
        body = messages.validate("ConfigSetRequest", await request.json())
        key = request.match_info["key"]
        self.config.setdefault(request.match_info["agent"], {})[key] = body["value"]
        return web.json_response(messages.validate(
            "ConfigSetResult", {"key": key, "value": body["value"], "applied": "at_restart"}))

    def _chat_of(self, agent: str, user_id: str, body: JsonObject) -> tuple[str | None, web.Response | None]:
        """The chat of a checked ``SessionCreateRequest`` or ``ChatSelectRequest``: an existing chat, or a new one.

        Give the chat ID, or the error answer.
        """
        if "chat" in body:
            chat_id = str(body["chat"])
            chat = self.chats.get(chat_id)
            if chat is None or chat["agent"] != agent or chat["user_id"] != user_id:
                return None, error(404, "not_found", "no such chat")
            return chat_id, None
        workspace = workspace_name(workspace=str(body["workspace"]))
        if workspace is None:
            return None, error(400, "bad_request", "the workspace must be one folder below the user root")
        invalid = self._settings_error(body=body)
        if invalid is not None:
            return None, invalid
        if (user_id, workspace) not in self.workspaces and body.get("force") is not True:
            return None, error(404, "workspace_not_found", f"no folder {workspace}")
        return self.add_chat(agent=agent, user_id=user_id, workspace=workspace, model=str(body["model"]),
                             effort=str(body.get("effort", self.default_effort))), None

    async def _create(self, request: web.Request) -> web.Response:
        try:
            body = messages.validate("SessionCreateRequest", await request.json())
        except messages.MessageError as exc:
            return error(400, "bad_request", str(exc))
        agent = request.match_info["agent"]
        refused = self._tools_error(tools=body.get("tools"), chat_id=None)
        if refused is not None:
            return refused
        chat_id, failed = self._chat_of(agent=agent, user_id=str(body["user_id"]), body=body)
        if failed is not None or chat_id is None:
            return failed or error(404, "not_found", "no such chat")
        if self.owner(chat_id=chat_id) is not None:
            return error(409, "chat_in_use", "another session has the chat")
        refused = self._tools_error(tools=body.get("tools"), chat_id=chat_id)
        if refused is not None:
            return refused
        tools = body.get("tools")
        session_id = self.add_session(agent=agent, client=str(body["client"]), user_id=str(body["user_id"]), chat=chat_id,
                                      tools=tools if isinstance(tools, dict) else None)
        if isinstance(body.get("instructions"), str):
            self.instructions[session_id] = str(body["instructions"])
        return web.json_response(self.session_body(session_id=session_id), status=201)

    async def _select(self, request: web.Request) -> web.Response:
        # As the broker: the check of the body comes before the search for the session.
        try:
            body = messages.validate("ChatSelectRequest", await request.json())
        except messages.MessageError as exc:
            return error(400, "bad_request", str(exc))
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        if session["state"] == "working":
            return error(409, "busy", "a command runs")
        session_id = str(session["id"])
        if body.get("chat") == session["chat"]:
            return web.json_response(self.session_body(session_id=session_id))
        chat_id, failed = self._chat_of(agent=str(session["agent"]), user_id=str(session["user_id"]), body=body)
        if failed is not None or chat_id is None:
            return failed or error(404, "not_found", "no such chat")
        if self.owner(chat_id=chat_id) is not None:
            return error(409, "chat_in_use", "another session has the chat")
        refused = self._tools_error(tools=session["tools"], chat_id=chat_id)
        if refused is not None:
            return refused
        self.change_chat(session_id=session_id, chat_id=chat_id)
        return web.json_response(self.session_body(session_id=session_id))

    async def _chats(self, request: web.Request) -> web.Response:
        user_id = request.query.get("user_id", "")
        if not messages.is_user_id(value=user_id):
            return error(400, "bad_request", "the query parameter user_id is required and must be a user ID")
        agent = request.match_info["agent"]
        chats: list[JsonValue] = [self.chat_body(chat_id=chat_id) for chat_id, chat in self.chats.items()
                                  if chat["agent"] == agent and chat["user_id"] == user_id]
        return web.json_response(messages.validate("ChatList", {"chats": chats}))

    async def _delete_chat(self, request: web.Request) -> web.Response:
        chat_id = request.match_info["chat"]
        chat = self.chats.get(chat_id)
        if chat is None or chat["agent"] != request.match_info["agent"]:
            return error(404, "not_found", "no such chat")
        if self.owner(chat_id=chat_id) is not None:
            return error(409, "chat_in_use", "a session has the chat as its current chat")
        if self.hold_deletions:
            return self._hold(request=request, kind="chat", target=chat_id)
        del self.chats[chat_id]
        return web.Response(status=204)

    def _hold(self, request: web.Request, kind: str, target: str) -> web.Response:
        """Store an open deletion. The same deletion again gives the stored one."""
        agent = request.match_info["agent"]
        for body in self.deletions.values():
            if (body["agent"], body["kind"], body["target"]) == (agent, kind, target):
                return web.json_response(body, status=202)
        self._next_id += 1
        body = messages.validate("Deletion", {
            "id": self._next_id, "agent": agent, "kind": kind, "target": target, "created_at": CREATED_AT,
            "attempts": 1, "last_error": "the agent is not reachable"})
        self.deletions[self._next_id] = body
        return web.json_response(body, status=202)

    async def _deletions(self, request: web.Request) -> web.Response:
        return web.json_response(messages.validate("DeletionList", {"deletions": list(self.deletions.values())}))

    async def _drop_deletion(self, request: web.Request) -> web.Response:
        number = request.match_info["id"]
        if not number.isdecimal() or self.deletions.pop(int(number), None) is None:
            return error(404, "not_found", "no such open deletion")
        return web.Response(status=204)

    async def _workspaces(self, request: web.Request) -> web.Response:
        user_id = request.query.get("user_id", "")
        if not messages.is_user_id(value=user_id):
            return error(400, "bad_request", "the query parameter user_id is required and must be a user ID")
        names: list[JsonValue] = [name for owner, name in sorted(self.workspaces) if owner == user_id]
        return web.json_response(messages.validate("WorkspaceList", {"workspaces": names}))

    async def _delete_user(self, request: web.Request) -> web.Response:
        user_id = request.match_info["user_id"]
        if not messages.is_user_id(value=user_id):
            return error(400, "bad_request", "the user is not a user ID")
        if self.hold_deletions:
            return self._hold(request=request, kind="user", target=user_id)
        agent = request.match_info["agent"]
        for session_id in [sid for sid, s in self.sessions.items() if (s["agent"], s["user_id"]) == (agent, user_id)]:
            self._remove_session(session_id=session_id)
        for chat_id in [cid for cid, c in self.chats.items() if (c["agent"], c["user_id"]) == (agent, user_id)]:
            del self.chats[chat_id]
        self.workspaces = {(owner, name) for owner, name in self.workspaces if owner != user_id}
        return web.Response(status=204)

    async def _models(self, request: web.Request) -> web.Response:
        models: list[JsonValue] = [{"id": model, "name": f"Claude {model.title()}"} for model in self.models]
        return web.json_response(messages.validate("ModelList", {"models": models, "default": self.models[0]}))

    async def _efforts(self, request: web.Request) -> web.Response:
        efforts: list[JsonValue] = list(self.efforts)
        return web.json_response(messages.validate("EffortList", {"efforts": efforts, "default": self.default_effort}))

    async def _settings(self, request: web.Request) -> web.Response:
        try:
            body = messages.validate("SessionSettingsRequest", await request.json())
        except messages.MessageError as exc:
            return error(400, "bad_request", str(exc))
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        invalid = self._settings_error(body=body)
        if invalid is not None:
            return invalid
        if session["state"] == "working":
            return error(409, "busy", "a command runs")
        chat = self.chats[str(session["chat"])]
        for key in ("model", "effort"):
            if key in body:
                chat[key] = body[key]
        if isinstance(body.get("instructions"), str):
            self.instructions[request.match_info["id"]] = str(body["instructions"])
        return web.json_response(self.session_body(session_id=str(session["id"])))

    async def _list(self, request: web.Request) -> web.Response:
        client = request.query.get("client")
        if not client:
            return error(400, "bad_request", "client is required")
        user_id = request.query.get("user_id")
        if user_id is not None and not messages.is_user_id(value=user_id):
            return error(400, "bad_request", "user is not a user ID")
        agent = request.match_info["agent"]
        sessions: list[JsonValue] = [
            self.session_body(session_id=sid) for sid, s in self.sessions.items()
            if s["agent"] == agent and s["client"] == client and (user_id is None or s["user_id"] == user_id)]
        return web.json_response(messages.validate("SessionList", {"sessions": sessions}))

    def _session(self, request: web.Request) -> JsonObject | None:
        session = self.sessions.get(request.match_info["id"])
        if session is None or session["agent"] != request.match_info["agent"]:
            return None
        return session

    async def _get(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        return web.json_response(self.session_body(session_id=str(session["id"])))

    async def _delete(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        session_id = str(session["id"])
        if self.hold_deletions:
            return self._hold(request=request, kind="session", target=session_id)
        self._remove_session(session_id=session_id)
        return web.Response(status=204)

    def _remove_session(self, session_id: str) -> None:
        session = self.sessions[session_id]
        if session["state"] == "working":
            # As the broker: the command stops first, as with an interrupt.
            scope: JsonObject = {"agent": session["agent"], "session": session_id}
            self.push(session_id, "notice", {**scope, "kind": "command_dropped",
                                             "command_id": self.last_command.get(session_id),
                                             "text": "interrupted: the session is deleted", "language": "en"})
            self.push(session_id, "state", {**scope, "state": "idle"})
        del self.sessions[session_id]
        self.close_streams(session_id)

    async def _command(self, request: web.Request) -> web.Response:
        try:
            body = messages.validate("CommandRequest", await request.json())
        except messages.MessageError as exc:
            return error(400, "bad_request", str(exc))
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        session_id = str(session["id"])
        if self.last_command.get(session_id) == body["id"]:
            return web.json_response(messages.validate("CommandAccepted", {"id": body["id"], "status": "duplicate"}),
                                     status=202)
        if session["state"] == "working":
            return error(409, "busy", "a command runs")
        self.last_command[session_id] = str(body["id"])
        session["state"] = "working"
        self.push(session_id, "state", {"agent": session["agent"], "session": session_id, "state": "working"})
        if body["text"] == "/clear":
            # As an agent: a new chat in the workspace of the chat before, then the state idle.
            old = self.chats[str(session["chat"])]
            new = self.add_chat(agent=str(session["agent"]), user_id=str(old["user_id"]), workspace=str(old["workspace"]),
                                model=str(old["model"]), effort=str(old["effort"]))
            self.change_chat(session_id=session_id, chat_id=new)
            session["state"] = "idle"
            self.push(session_id, "state", {"agent": session["agent"], "session": session_id, "state": "idle"})
        if self.on_command is not None:
            self.on_command(session_id, body)
        return web.json_response(messages.validate("CommandAccepted", {"id": body["id"], "status": "accepted"}),
                                 status=202)

    async def _interrupt(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        session["state"] = "idle"
        return web.json_response(messages.validate("SessionResult", {"session_state": "idle"}))

    async def _stream(self, request: web.Request, queues: list[asyncio.Queue[bytes]], first: bytes | None) -> web.StreamResponse:
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache"})
        await response.prepare(request)
        queue: asyncio.Queue[bytes] = asyncio.Queue()
        queues.append(queue)
        try:
            if first is not None:
                await response.write(first)
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), self.heartbeat_interval)
                except TimeoutError:
                    await response.write(sse.COMMENT)
                    continue
                if item == CLOSE:
                    break
                await response.write(item)
        finally:
            queues.remove(queue)
        return response

    async def _session_events(self, request: web.Request) -> web.StreamResponse:
        session_id = request.match_info["id"]
        self.stream_connects[session_id] += 1
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        if self.stream_status is not None and self.stream_hang:
            hang = web.StreamResponse(status=self.stream_status, headers={"Content-Length": "100"})
            await hang.prepare(request)
            await asyncio.Event().wait()   # the test stops the broker; the server cancels this handler
        if self.stream_status is not None:
            return error(self.stream_status, "agent_unavailable", "forced by the test")
        state = sse.encode("state", {"agent": session["agent"], "session": session_id, "state": session["state"]})
        return await self._stream(request, self._streams[session_id], state)

    async def _broker_events(self, request: web.Request) -> web.StreamResponse:
        self.broker_connects += 1
        return await self._stream(request, self._broker_streams, None)
