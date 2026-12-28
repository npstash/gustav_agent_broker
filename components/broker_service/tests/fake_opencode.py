"""A fake OpenCode 2.4.2 for the tests of the provider opencode: the routes and the event shapes that the provider uses.

The shapes come from the OpenAPI document of OpenCode 2.4.2 and from live probes on the target host.
The routes of the folders: ``GET /api/fs/list`` gives 200 for a folder and 404 with ``FileNotFoundError`` for a
missing one (probed). ``GET /api/fs/list`` gives each entry with ``path`` and ``type`` (OpenAPI document).
``POST /api/shell`` runs one command; the fake runs only ``mkdir -p -- <path>`` and ``rm -rf -- <path>``.
Assumption, not probed: the shape ``{"data": {"id", "status", "exitCode"}}`` of the shell answers.
Assumption, not probed: ``PATCH /api/session/{id}`` changes the ``permissions`` of a session, and ``GET`` gives them.
``patch_permissions`` False makes an OpenCode that keeps the rules: the provider must then refuse the chat.
Assumption, not probed: ``PATCH /api/session/{id}`` replaces ``metadata``. ``merge_metadata`` True makes an OpenCode
that merges the new keys into the old metadata.
"""
from __future__ import annotations

import asyncio
import copy
import json
import shlex
import socket
import time
from collections.abc import Awaitable, Callable

from aiohttp import web

from gustav_agent_broker_client.jsontypes import JsonObject, JsonValue

PASSWORD = "secret"
MODELS: list[JsonValue] = [{"id": "@cf/openai/gpt-oss-20b", "providerID": "cloudflare", "name": "GPT OSS 20B"},
                           {"id": "qwen3:4b-instruct", "providerID": "ollama", "name": "Qwen3 4B"}]


class FakeOpencode:
    def __init__(self, password: str = PASSWORD) -> None:
        self.password = password
        self.sessions: dict[str, JsonObject] = {}
        self.requests: list[tuple[str, str, JsonValue]] = []
        self.prompts: dict[str, list[JsonObject]] = {}
        self.context: dict[str, list[JsonValue]] = {}
        self._streams: list[asyncio.Queue[JsonObject]] = []
        self._next = 0
        # The folders in the container; the shell commands; the status of /api/fs/list instead of the folder check.
        self.folders: set[str] = set()
        self.shell_commands: list[JsonObject] = []
        self.fs_status: int | None = None
        self.mkdir_works = True
        self.remove_works = True
        self.files: set[str] = set()
        # GET /api/model leaves out the cloudflare models for this count of requests, as after a start of OpenCode.
        self.partial_model_lists = 0
        # GET /api/model gives an empty list and GET /api/model/default null for this count of requests of the list,
        # as at the first request to a location that OpenCode starts again.
        self.empty_model_lists = 0
        # PATCH /api/session/{id} changes the permission rules. False: it keeps them, with no error.
        self.patch_permissions = True
        # PATCH /api/session/{id} merges the keys of the new metadata into the old metadata.
        self.merge_metadata = False
        # The IDs of the sessions whose PATCH of the metadata gives 500.
        self.fail_metadata: set[str] = set()
        # GET /api/session takes its snapshot, then waits for this event before it answers.
        self.hold_list: asyncio.Event | None = None
        # POST /api/session and each PATCH /api/session/{id} wait for these events before they act.
        self.hold_create: asyncio.Event | None = None
        self.hold_patch: asyncio.Event | None = None
        # GET /api/event waits for this event before it answers.
        self.hold_events: asyncio.Event | None = None
        # GET /api/session gives a next cursor on each page.
        self.endless_pages = False
        # A prompt makes the session busy, and an interrupt makes it idle, as a model that answers slowly.
        self.busy_on_prompt = False
        self.port = 0
        self._runner: web.AppRunner | None = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def start(self) -> None:
        app = web.Application(middlewares=[self._auth])
        app.add_routes([
            web.get("/api/model", self._models), web.get("/api/model/default", self._default),
            web.post("/api/session", self._create), web.get("/api/session", self._list),
            web.get("/api/session/{id}", self._get), web.delete("/api/session/{id}", self._delete),
            web.patch("/api/session/{id}", self._patch),
            web.post("/api/session/{id}/model", self._model), web.post("/api/session/{id}/prompt", self._prompt),
            web.post("/api/session/{id}/interrupt", self._interrupt), web.get("/api/session/{id}/context", self._ctx),
            web.get("/api/event", self._events),
            web.get("/api/fs/list", self._fs_list), web.post("/api/shell", self._shell),
            web.get("/api/shell/{id}", self._shell_state), web.get("/api/shell/{id}/output", self._shell_output),
        ])
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        self._runner = web.AppRunner(app, shutdown_timeout=0.2)
        await self._runner.setup()
        await web.SockSite(self._runner, sock).start()

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()

    @web.middleware
    async def _auth(self, request: web.Request,
                    handler: Callable[[web.Request], Awaitable[web.StreamResponse]]) -> web.StreamResponse:
        import base64
        expected = "Basic " + base64.b64encode(f"opencode:{self.password}".encode()).decode()
        if request.headers.get("Authorization") != expected:
            return web.json_response({"_tag": "UnauthorizedError", "message": "Authentication required"}, status=401)
        body: JsonValue = await request.json() if request.can_read_body else None
        self.requests.append((request.method, request.path, body))
        request["body"] = body
        return await handler(request)

    def emit(self, kind: str, data: JsonObject) -> None:
        item: JsonObject = {"id": f"evt_{time.time_ns()}", "type": kind, "data": data}
        for queue in self._streams:
            queue.put_nowait(item)

    async def _models(self, request: web.Request) -> web.Response:
        if self.empty_model_lists > 0:
            self.empty_model_lists -= 1
            return web.json_response({"location": {"directory": "/w"}, "data": []})
        if self.partial_model_lists > 0:
            self.partial_model_lists -= 1
            partial = [m for m in MODELS if isinstance(m, dict) and m.get("providerID") != "cloudflare"]
            return web.json_response({"location": {"directory": "/w"}, "data": partial})
        return web.json_response({"location": {"directory": "/w"}, "data": MODELS})

    async def _default(self, request: web.Request) -> web.Response:
        default = None if self.empty_model_lists > 0 else MODELS[0]
        return web.json_response({"location": {"directory": "/w"}, "data": default})

    async def _create(self, request: web.Request) -> web.Response:
        if self.hold_create is not None:
            await self.hold_create.wait()
        body = request["body"]
        assert isinstance(body, dict)
        self._next += 1
        sid = f"ses_{self._next}"
        now = int(time.time() * 1000)
        self.sessions[sid] = {"id": sid, "projectID": "p", "cost": 0, "tokens": {}, "location": body["location"],
                              "model": {**body["model"], "variant": "default"}, "metadata": body.get("metadata", {}),
                              "permissions": body.get("permissions", []), "time": {"created": now, "updated": now}}
        return web.json_response({"data": self.sessions[sid]})

    async def _list(self, request: web.Request) -> web.Response:
        snapshot = copy.deepcopy(list(self.sessions.values()))
        if self.hold_list is not None:
            await self.hold_list.wait()
        following = "next-page" if self.endless_pages else None
        return web.json_response({"data": snapshot, "cursor": {"previous": None, "next": following}})

    def _found(self, request: web.Request) -> JsonObject | None:
        return self.sessions.get(request.match_info["id"])

    async def _get(self, request: web.Request) -> web.Response:
        found = self._found(request)
        return web.json_response({"data": found}) if found else web.json_response({}, status=404)

    async def _delete(self, request: web.Request) -> web.Response:
        return web.Response(status=204) if self.sessions.pop(request.match_info["id"], None) else \
            web.json_response({}, status=404)

    async def _patch(self, request: web.Request) -> web.Response:
        if self.hold_patch is not None:
            await self.hold_patch.wait()
        found = self._found(request)
        body = request["body"]
        if found is None or not isinstance(body, dict):
            return web.json_response({}, status=404)
        if "metadata" in body:
            if request.match_info["id"] in self.fail_metadata:
                return web.json_response({"_tag": "InternalError"}, status=500)
            old = found.get("metadata")
            new = body["metadata"]
            merged = {**old, **new} if self.merge_metadata and isinstance(old, dict) and isinstance(new, dict) else new
            found["metadata"] = merged
        if "permissions" in body and self.patch_permissions:
            found["permissions"] = body["permissions"]
        return web.json_response({"data": found})

    def add_chat(self, directory: str, metadata: JsonObject | None = None,
                 permissions: list[JsonValue] | None = None, parent: str | None = None) -> str:
        """A session of OpenCode that another tool made in ``directory``. Give its ID."""
        self._next += 1
        sid = f"ses_{self._next}"
        now = int(time.time() * 1000)
        self.sessions[sid] = {"id": sid, "projectID": "p", "location": {"directory": directory},
                              "model": {"id": "qwen3:4b-instruct", "providerID": "ollama", "variant": "default"},
                              "metadata": metadata or {}, "permissions": permissions or [],
                              "time": {"created": now, "updated": now}}
        if parent is not None:
            self.sessions[sid]["parentID"] = parent
        return sid

    async def _model(self, request: web.Request) -> web.Response:
        found = self._found(request)
        body = request["body"]
        if found is None or not isinstance(body, dict):
            return web.json_response({}, status=404)
        found["model"] = body["model"]
        return web.Response(status=204)

    async def _prompt(self, request: web.Request) -> web.Response:
        sid = request.match_info["id"]
        body = request["body"]
        assert isinstance(body, dict)
        if body.get("text") == "fail":       # a prompt that OpenCode refuses
            return web.json_response({"_tag": "InternalError"}, status=500)
        known = self.prompts.setdefault(sid, [])
        if any(p["id"] == body["id"] for p in known):
            return web.json_response({"_tag": "ConflictError"}, status=409)
        known.append(body)
        times = self.sessions[sid]["time"]
        if self.busy_on_prompt and isinstance(times, dict):
            times["busy"] = int(time.time() * 1000)
        return web.json_response({"data": {"id": body["id"], "sessionID": sid, "type": "user"}})

    async def _interrupt(self, request: web.Request) -> web.Response:
        found = self._found(request)
        times = found.get("time") if found is not None else None
        if self.busy_on_prompt and isinstance(times, dict):
            times["idle"] = int(time.time() * 1000) + 1
        return web.json_response({"interrupted": False})

    async def _ctx(self, request: web.Request) -> web.Response:
        return web.json_response({"data": self.context.get(request.match_info["id"], [])})

    async def _events(self, request: web.Request) -> web.StreamResponse:
        if self.hold_events is not None:
            await self.hold_events.wait()
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)
        queue: asyncio.Queue[JsonObject] = asyncio.Queue()
        self._streams.append(queue)
        await response.write(b'data: {"type":"server.connected","data":{}}\n\n')
        try:
            while True:
                item = await queue.get()
                await response.write(f"data: {json.dumps(item)}\n\n".encode())
        finally:
            self._streams.remove(queue)

    async def _fs_list(self, request: web.Request) -> web.Response:
        if self.fs_status is not None:
            return web.json_response({"_tag": "InternalError"}, status=self.fs_status)
        path = request.query.get("path", "")
        if path in self.folders:
            entries: list[JsonValue] = [
                {"path": child.removeprefix("/home/opencode/workspace/") + suffix, "type": kind}
                for known, kind, suffix in ((self.folders, "directory", "/"), (self.files, "file", ""))
                for child in sorted(known) if child.rpartition("/")[0] == path]
            return web.json_response({"location": {"directory": "/home/opencode/workspace"}, "data": entries})
        return web.json_response({"_tag": "FileNotFoundError", "message": f"no such file: {path}"}, status=404)

    async def _shell(self, request: web.Request) -> web.Response:
        body = request["body"]
        assert isinstance(body, dict) and set(body) == {"command"}
        self.shell_commands.append(body)
        argv = shlex.split(str(body["command"]))
        works = self.mkdir_works and argv[:3] == ["mkdir", "-p", "--"] and len(argv) == 4
        if works:
            parts = argv[3].split("/")
            self.folders |= {"/".join(parts[:count]) for count in range(2, len(parts) + 1)}
        if self.remove_works and argv[:3] == ["rm", "-rf", "--"] and len(argv) == 4:
            self.folders = {path for path in self.folders if path != argv[3] and not path.startswith(argv[3] + "/")}
        sid = f"shl_{len(self.shell_commands)}"
        return web.json_response({"data": {"id": sid, "status": "running"}})

    async def _shell_state(self, request: web.Request) -> web.Response:
        return web.json_response({"data": {"id": request.match_info["id"], "status": "exited",
                                           "exitCode": 0 if self.mkdir_works else 1}})

    async def _shell_output(self, request: web.Request) -> web.Response:
        return web.json_response({"data": [{"text": "mkdir: cannot create directory: Permission denied"}]})
