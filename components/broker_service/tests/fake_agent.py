"""A fake agent for the tests of the broker: the agent API.

It runs on 127.0.0.1 with HTTP. It records the header ``Authorization`` of each request. It implements only what the
tests need. The tests control its sessions, its chats, its events, its errors and the end of its
streams. The command ``/clear`` gives the session a new chat in the same workspace.
"""
from __future__ import annotations

import asyncio
import socket
from collections import defaultdict
from dataclasses import dataclass, field

from aiohttp import web
from aiohttp.typedefs import Handler

from gustav_agent_broker_client import messages, sse
from gustav_agent_broker_client.jsontypes import JsonObject, JsonValue

CREATED_AT = "2026-11-16T10:00:00Z"
# The agent does not know its name in the broker. It writes this name; the broker replaces it.
OWN_NAME = "local-agent"
CLOSE = b""   # an item of a stream queue: close the stream


def workspace_of(path: str) -> str | None:
    """The folder of a workspace below the user root: ``/x``, ``./x`` and ``x`` give ``x``. None for another path.

    The rules of the broker: one folder, no first ``.``, no control character, nothing that is removed or trimmed.
    """
    name = path[2:] if path.startswith("./") else path.removeprefix("/")
    if not name or "/" in name or name.startswith(".") or any(ord(c) < 32 or ord(c) == 127 for c in name):
        return None
    return name


def error(status: int, code: str, text: str) -> web.Response:
    return web.json_response(messages.error_body(code, text), status=status)


MODELS = ("opus", "sonnet")
EFFORTS = ("low", "medium", "high")


@dataclass
class FakeAgent:
    """The state of the fake agent. The tests change it and read it."""
    version: str = "2.0"
    # Session ID -> id, agent, client, user, state, tools, and the ID of the current chat in "chat".
    sessions: dict[str, JsonObject] = field(default_factory=dict)
    # Chat ID -> the Chat without the field session: the agent finds the session of a chat in ``sessions``.
    chats: dict[str, JsonObject] = field(default_factory=dict)
    workspaces: set[tuple[str, str]] = field(default_factory=lambda: {("user-1", "x")})   # (user ID, folder)
    config: dict[str, JsonValue] = field(default_factory=lambda: {"claude.model": "opus", "log.level": "INFO"})
    last_command: dict[str, str] = field(default_factory=dict)
    requests: list[tuple[str, str]] = field(default_factory=list)
    # The header Authorization of each request, None for a request without it.
    authorizations: list[str | None] = field(default_factory=list)
    # The header Authorization that the agent accepts. None: the agent accepts each request.
    expected_authorization: str | None = None
    # A forced raw answer for the next request that is not a stream: (status, body).
    raw_next: tuple[int, bytes] | None = None
    # The headers of the forced raw answer, e.g. ``Location``.
    raw_next_headers: dict[str, str] = field(default_factory=dict)
    # DELETE /users/{user_id} waits for this event before it acts.
    hold_delete: asyncio.Event | None = None
    session_connects: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    session_ends: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    agent_connects: int = 0
    port: int = 0
    _streams: dict[str, list[asyncio.Queue[bytes]]] = field(default_factory=lambda: defaultdict(list))
    _agent_streams: list[asyncio.Queue[bytes]] = field(default_factory=list)
    _runner: web.AppRunner | None = None
    _next_id: int = 0

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def running(self) -> bool:
        return self._runner is not None

    async def start(self) -> None:
        """Start the server. A second start uses the same port, so the broker finds the agent again."""
        app = web.Application(middlewares=[self._middleware])
        app.add_routes([
            web.get("/status", self._status),
            web.get("/config", self._config_all),
            web.get("/config/{key}", self._config_get),
            web.put("/config/{key}", self._config_set),
            web.get("/events", self._agent_events),
            web.get("/models", self._models),
            web.get("/efforts", self._efforts),
            web.put("/sessions/{id}/settings", self._settings),
            web.post("/sessions/{id}/chat", self._select),
            web.get("/chats", self._chats),
            web.delete("/chats/{chat}", self._delete_chat),
            web.get("/workspaces", self._workspaces),
            web.delete("/users/{user_id}", self._delete_user),
            web.post("/sessions", self._create),
            web.get("/sessions", self._list),
            web.get("/sessions/{id}", self._get),
            web.delete("/sessions/{id}", self._delete),
            web.get("/sessions/{id}/events", self._session_events),
            web.post("/sessions/{id}/commands", self._command),
            web.post("/sessions/{id}/interrupt", self._interrupt),
        ])
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", self.port))
        self.port = sock.getsockname()[1]
        self._runner = web.AppRunner(app, handler_cancellation=True, shutdown_timeout=0.5)
        await self._runner.setup()
        await web.SockSite(self._runner, sock).start()

    async def stop(self) -> None:
        self.close_all_streams()
        runner, self._runner = self._runner, None
        if runner is not None:
            await runner.cleanup()

    # --- Control by a test -------------------------------------------------------------

    def add_chat(self, user_id: str = "user-1", workspace: str = "x", model: str = "opus", effort: str = "medium") -> str:
        """Add a chat that no session has. Give its ID."""
        self._next_id += 1
        chat_id = f"chat_{self._next_id}"
        self.workspaces.add((user_id, workspace))
        self.chats[chat_id] = {
            "id": chat_id, "agent": OWN_NAME, "user_id": user_id, "workspace": workspace,
            "workspace_path": f"/work/{user_id}/{workspace}", "model": model, "effort": effort, "title": None,
            "created_at": CREATED_AT, "last_modified": CREATED_AT}
        return chat_id

    def add_session(self, client: str = "client-1", user_id: str = "user-1", workspace: str = "x", state: str = "idle",
                    model: str = "opus", effort: str = "medium", tools: JsonObject | None = None,
                    chat: str | None = None) -> str:
        """Add a session with a new chat, or with the chat ``chat``. Give its ID."""
        chat_id = chat if chat is not None else self.add_chat(user_id=user_id, workspace=workspace, model=model, effort=effort)
        self._next_id += 1
        session_id = f"ses_{self._next_id}"
        self.sessions[session_id] = {
            "id": session_id, "agent": OWN_NAME, "client": client, "user_id": user_id, "state": state,
            "tools": tools if tools is not None else {"allow": None, "deny": []}, "chat": chat_id}
        return session_id

    def owner(self, chat_id: str) -> str | None:
        """The ID of the session that has the chat as its current chat, or None."""
        return next((sid for sid, session in self.sessions.items() if session["chat"] == chat_id), None)

    def chat_body(self, chat_id: str) -> JsonObject:
        return {**self.chats[chat_id], "session": self.owner(chat_id=chat_id)}

    def session_body(self, session_id: str) -> JsonObject:
        session = self.sessions[session_id]
        return {**session, "chat": self.chat_body(chat_id=str(session["chat"]))}

    def change_chat(self, session_id: str, chat_id: str) -> None:
        """Make the chat the current chat of the session, and send the event ``chat``."""
        self.sessions[session_id]["chat"] = chat_id
        self.push(session_id=session_id, event="chat", body={"chat": self.chat_body(chat_id=chat_id)})

    def open_streams(self, session_id: str) -> int:
        return len(self._streams[session_id])

    @property
    def open_agent_streams(self) -> int:
        return len(self._agent_streams)

    def push(self, session_id: str, event: str, body: JsonObject) -> None:
        """Send an event of the agent API to each open stream of the session. Check it first."""
        self.push_raw(session_id, sse.encode(event, messages.validate_agent_event(event, {"session": session_id, **body})))

    def push_raw(self, session_id: str, data: bytes) -> None:
        for queue in self._streams[session_id]:
            queue.put_nowait(data)

    def push_agent(self, event: str, body: JsonObject) -> None:
        for queue in self._agent_streams:
            queue.put_nowait(sse.encode(event, messages.validate_agent_event(event, body)))

    def set_state(self, session_id: str, state: str) -> None:
        self.sessions[session_id]["state"] = state
        self.push(session_id, "state", {"state": state})

    def close_streams(self, session_id: str) -> None:
        for queue in self._streams[session_id]:
            queue.put_nowait(CLOSE)

    def close_all_streams(self) -> None:
        for queues in [*self._streams.values(), self._agent_streams]:
            for queue in queues:
                queue.put_nowait(CLOSE)

    # --- The agent API -----------------------------------------------------------------

    @web.middleware
    async def _middleware(self, request: web.Request, handler: Handler) -> web.StreamResponse:
        self.requests.append((request.method, request.path_qs))
        self.authorizations.append(request.headers.get("Authorization"))
        if self.expected_authorization is not None and request.headers.get("Authorization") != self.expected_authorization:
            return web.json_response({"error": "unauthorized", "message": "give the login of the agent API"}, status=401)
        if self.raw_next is not None and not request.path.endswith("/events"):
            status, raw = self.raw_next
            self.raw_next = None
            headers, self.raw_next_headers = self.raw_next_headers, {}
            return web.Response(status=status, body=raw, content_type="application/json", headers=headers)
        return await handler(request)

    async def _status(self, request: web.Request) -> web.Response:
        open_sessions = sum(1 for queues in self._streams.values() if queues)
        return web.json_response(messages.validate(
            "AgentStatus", {"uptime_s": 1, "version": self.version, "open_sessions": open_sessions}))

    async def _config_all(self, request: web.Request) -> web.Response:
        values: list[JsonValue] = [{"key": k, "value": v} for k, v in self.config.items()]
        return web.json_response(messages.validate("ConfigValues", {"values": values}))

    async def _config_get(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        if key not in self.config:
            return error(404, "not_found", f"no key {key}")
        return web.json_response(messages.validate("ConfigValue", {"key": key, "value": self.config[key]}))

    async def _config_set(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        body = messages.validate("ConfigSetRequest", await request.json())
        if key not in self.config:
            return error(404, "not_found", f"no key {key}")
        self.config[key] = body["value"]
        return web.json_response(messages.validate(
            "ConfigSetResult", {"key": key, "value": body["value"], "applied": "now"}))

    def _chat_of(self, user_id: str, body: JsonObject) -> tuple[str | None, web.Response | None]:
        """The chat of a checked ``SessionCreateRequest`` or ``ChatSelectRequest``: an existing chat, or a new one.

        Give the chat ID, or the error answer.
        """
        if "chat" in body:
            chat = self.chats.get(str(body["chat"]))
            if chat is None or chat["user_id"] != user_id:
                return None, error(404, "not_found", "no such chat")
            return str(chat["id"]), None
        workspace = workspace_of(str(body["workspace"]))
        if workspace is None:
            return None, error(400, "bad_request", "the workspace must be one folder below the user root")
        if (user_id, workspace) not in self.workspaces and body.get("force") is not True:
            return None, error(404, "workspace_not_found", f"no folder {workspace}")
        effort = str(body.get("effort", "medium"))
        if body["model"] not in MODELS or effort not in EFFORTS:
            return None, error(400, "invalid_setting", "unknown model or effort")
        return self.add_chat(user_id=user_id, workspace=workspace, model=str(body["model"]), effort=effort), None

    async def _create(self, request: web.Request) -> web.Response:
        try:
            body = messages.validate("SessionCreateRequest", await request.json())
        except messages.MessageError as exc:
            return error(400, "bad_request", str(exc))
        user_id = str(body["user_id"])
        chat_id, failed = self._chat_of(user_id=user_id, body=body)
        if failed is not None or chat_id is None:
            return failed or error(404, "not_found", "no such chat")
        if self.owner(chat_id=chat_id) is not None:
            return error(409, "chat_in_use", "another session has the chat")
        tools = body.get("tools")
        session_id = self.add_session(client=str(body["client"]), user_id=user_id, chat=chat_id,
                                      tools=tools if isinstance(tools, dict) else None)
        return web.json_response(self.session_body(session_id=session_id), status=201)

    async def _select(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        try:
            body = messages.validate("ChatSelectRequest", await request.json())
        except messages.MessageError as exc:
            return error(400, "bad_request", str(exc))
        session_id = str(session["id"])
        if session["state"] == "working":
            return error(409, "busy", "a command runs")
        if body.get("chat") == session["chat"]:
            return web.json_response(self.session_body(session_id=session_id))
        chat_id, failed = self._chat_of(user_id=str(session["user_id"]), body=body)
        if failed is not None or chat_id is None:
            return failed or error(404, "not_found", "no such chat")
        if self.owner(chat_id=chat_id) is not None:
            return error(409, "chat_in_use", "another session has the chat")
        self.change_chat(session_id=session_id, chat_id=chat_id)
        return web.json_response(self.session_body(session_id=session_id))

    async def _chats(self, request: web.Request) -> web.Response:
        user_id = request.query.get("user_id", "")
        if not messages.is_user_id(value=user_id):
            return error(400, "bad_request", "the query parameter user_id is required and must be a user ID")
        chats: list[JsonValue] = [self.chat_body(chat_id=chat_id) for chat_id, chat in self.chats.items()
                                  if chat["user_id"] == user_id]
        return web.json_response({"chats": chats})

    async def _delete_chat(self, request: web.Request) -> web.Response:
        chat_id = request.match_info["chat"]
        if chat_id not in self.chats:
            return error(404, "not_found", "no such chat")
        if self.owner(chat_id=chat_id) is not None:
            return error(409, "chat_in_use", "a session has the chat as its current chat")
        del self.chats[chat_id]
        return web.Response(status=204)

    async def _workspaces(self, request: web.Request) -> web.Response:
        user_id = request.query.get("user_id", "")
        if not messages.is_user_id(value=user_id):
            return error(400, "bad_request", "the query parameter user_id is required and must be a user ID")
        names: list[JsonValue] = [name for owner, name in sorted(self.workspaces) if owner == user_id]
        return web.json_response({"workspaces": names})

    async def _delete_user(self, request: web.Request) -> web.Response:
        user_id = request.match_info["user_id"]
        if not messages.is_user_id(value=user_id):
            return error(400, "bad_request", "the user is not a user ID")
        if self.hold_delete is not None:
            await self.hold_delete.wait()
        for session_id in [sid for sid, session in self.sessions.items() if session["user_id"] == user_id]:
            self._remove_session(session_id=session_id)
        self.chats = {chat_id: chat for chat_id, chat in self.chats.items() if chat["user_id"] != user_id}
        self.workspaces = {(owner, name) for owner, name in self.workspaces if owner != user_id}
        return web.Response(status=204)

    async def _models(self, request: web.Request) -> web.Response:
        return web.json_response({"models": [{"id": m, "name": m.title()} for m in MODELS], "default": "opus"})

    async def _efforts(self, request: web.Request) -> web.Response:
        return web.json_response({"efforts": list(EFFORTS), "default": "medium"})

    async def _settings(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        try:
            body = messages.validate("SessionSettingsRequest", await request.json())
        except messages.MessageError as exc:
            return error(400, "bad_request", str(exc))
        if body.get("model", "opus") not in MODELS or body.get("effort", "medium") not in EFFORTS:
            return error(400, "invalid_setting", "unknown model or effort")
        if session["state"] == "working":
            return error(409, "busy", "a command runs")
        chat = self.chats[str(session["chat"])]
        for key in ("model", "effort"):
            if key in body:
                chat[key] = body[key]
        return web.json_response(self.session_body(session_id=str(session["id"])))

    async def _list(self, request: web.Request) -> web.Response:
        sessions: list[JsonValue] = [self.session_body(session_id=sid) for sid in self.sessions]
        return web.json_response({"sessions": sessions})

    def _session(self, request: web.Request) -> JsonObject | None:
        return self.sessions.get(request.match_info["id"])

    async def _get(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        return web.json_response(self.session_body(session_id=str(session["id"])))

    async def _delete(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        self._remove_session(session_id=str(session["id"]))
        return web.Response(status=204)

    def _remove_session(self, session_id: str) -> None:
        if self.sessions[session_id]["state"] == "working":
            # The command stops first, as with an interrupt.
            self.push(session_id, "notice", {"kind": "command_dropped", "command_id": self.last_command.get(session_id),
                                             "text": "interrupted: the session is deleted"})
            self.set_state(session_id, "idle")
        del self.sessions[session_id]
        self.close_streams(session_id)

    async def _command(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        body = messages.validate("CommandRequest", await request.json())
        session_id = str(session["id"])
        command_id = str(body["id"])
        if self.last_command.get(session_id) == command_id:
            return web.json_response({"id": command_id, "status": "duplicate"}, status=202)
        if session["state"] == "working":
            return error(409, "busy", "a command runs")
        self.last_command[session_id] = command_id
        self.set_state(session_id, "working")
        if body["text"] == "/clear":
            # A new chat in the workspace of the current chat. The chat before it stays.
            old = self.chats[str(session["chat"])]
            new = self.add_chat(user_id=str(session["user_id"]), workspace=str(old["workspace"]), model=str(old["model"]),
                                effort=str(old["effort"]))
            self.change_chat(session_id=session_id, chat_id=new)
            self.set_state(session_id, "idle")
        return web.json_response({"id": command_id, "status": "accepted"}, status=202)

    async def _interrupt(self, request: web.Request) -> web.Response:
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        self.set_state(str(session["id"]), "idle")
        return web.json_response({"session_state": "idle"})

    async def _stream(self, request: web.Request, queues: list[asyncio.Queue[bytes]],
                      first: bytes | None) -> web.StreamResponse:
        """Write the items of a queue. No heartbeat: an agent sends none."""
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache"})
        await response.prepare(request)
        queue: asyncio.Queue[bytes] = asyncio.Queue()
        queues.append(queue)
        try:
            if first is not None:
                await response.write(first)
            while True:
                item = await queue.get()
                if item == CLOSE:
                    break
                await response.write(item)
        finally:
            queues.remove(queue)
        return response

    async def _session_events(self, request: web.Request) -> web.StreamResponse:
        session_id = request.match_info["id"]
        session = self._session(request)
        if session is None:
            return error(404, "not_found", "no session")
        self.session_connects[session_id] += 1
        state = sse.encode("state", {"session": session_id, "state": session["state"]})
        try:
            return await self._stream(request, self._streams[session_id], state)
        finally:
            self.session_ends[session_id] += 1

    async def _agent_events(self, request: web.Request) -> web.StreamResponse:
        self.agent_connects += 1
        return await self._stream(request, self._agent_streams, None)
