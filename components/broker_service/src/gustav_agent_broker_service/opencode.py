"""The provider ``opencode``: the broker API on the HTTP API of OpenCode 2.4.2.

A chat is a session of OpenCode. The folder of a chat is ``<workspace root>/<user>/<workspace>``. A broker session
has an ID that the provider makes. Its data (client, user, tool policy, instructions, last command) is in the
metadata of its current chat at OpenCode, and moves with a change of the chat. The provider keeps no state on disk:
it keeps an index session -> chat in memory and makes it again from ``GET /api/session``. The model is the model of
the chat, the tool policy also its permission rules. The live events come from the event stream of OpenCode
(``/api/event``), filtered by the current chat.

The provider keeps the running command of each chat in memory (``RunningCommands``). A session stream that
opens after OpenCode delivered the command gets the command ID from it. Without an entry, e.g. after a restart
of the broker, the stream reads the command ID from the context of the chat.

The provider checks and makes a workspace folder with the API of OpenCode: ``GET /api/fs/list`` and
``POST /api/shell``. It needs no Docker.
"""
from __future__ import annotations

import asyncio
import codecs
import json
import shlex
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal
from urllib.parse import quote

import aiohttp
from gustav_agent_broker_client import messages
from gustav_agent_broker_client.jsontypes import JsonObject, JsonValue
from gustav_agent_broker_client.messages import MessageError
from yarl import URL

from . import logs
from .errors import AgentError, AgentUnavailableError
from .provider import AgentProvider, BasicLogin, Event, UpstreamStream

log = logs.get("opencode")

EFFORT = "auto"         # OpenCode has no effort for the broker
PAGE_LIMIT = 100
PAGE_COUNT_MAX = 100    # PAGE_COUNT_MAX: the maximum of pages of GET /api/session
# OpenCode asks before it reads an env file. A broker session has no person to answer: deny it.
ENV_RULES: list[JsonValue] = [{"action": "read", "resource": "*.env", "effect": "deny"},
                              {"action": "read", "resource": "*.env.*", "effect": "deny"}]
# The wait for the shell command that makes a workspace folder, and the interval of its checks.
FOLDER_WAIT_S = 5.0
FOLDER_POLL_S = 0.1
# OpenCode loads the providers of a location in the background. It starts a location again at the first request
# after an idle time (about 1 h). Until the load ends, GET /api/model gives a partial or an empty list.
# The wait for a requested model that is not in the list, the wait for an empty list, and the interval of the checks.
MODEL_WAIT_S = 30.0
MODEL_LIST_WAIT_S = 10.0
MODEL_POLL_S = 0.5
# The deletion of a working session: the maximum wait for the end of the interrupted turn, and the interval of the
# checks of the state.
INTERRUPT_WAIT_S = 10.0
INTERRUPT_POLL_S = 0.1
# USER_DELETE_TIMEOUT: the wait for the removal of the folder of a user.
USER_DELETE_WAIT_S = 300.0
SESSION = "session"         # chat metadata: the data of the broker session that has the chat as its current chat
SESSION_PREFIX = "bs_"      # the start of a session ID that the provider makes
OWN_LANGUAGE = "en"         # the language of each status text that the provider writes itself
# The states of a shell command of POST /api/shell that end it. Assumption: OpenCode 2.4.2 gives one of them in
# "status" or "state" of GET /api/shell/{id}. The provider also checks the folder itself, so an unknown state
# only makes the wait longer.
SHELL_END_STATES = frozenset({"exited", "completed", "complete", "done", "finished", "succeeded", "success",
                              "failed", "error", "killed", "stopped", "timeout", "cancelled"})


def message_id(command_id: str) -> str:
    """The message ID of OpenCode for a command ID of the broker (a UUID): ``msg_`` and the hex digits."""
    try:
        return "msg_" + uuid.UUID(command_id).hex
    except ValueError:
        raise AgentError(400, messages.error_body("bad_request", "the command ID is not a UUID")) from None


def command_id(message: str) -> str | None:
    """The command ID of the broker for a message ID of OpenCode, or None for a message of another tool."""
    if not message.startswith("msg_"):
        return None
    try:
        return str(uuid.UUID(hex=message[4:]))
    except ValueError:
        return None


def permission_rules(tools: JsonObject | None) -> list[JsonValue]:
    """The permission rules of a session for a ToolPolicy. ``allow`` null adds no rule; the deny rules come last."""
    rules: list[JsonValue] = []
    if tools is not None:
        allow, deny = tools.get("allow"), tools.get("deny")
        if isinstance(allow, list):
            rules.append({"action": "*", "resource": "*", "effect": "deny"})
            rules += [{"action": str(name), "resource": "*", "effect": "allow"} for name in allow]
        if isinstance(deny, list):
            rules += [{"action": str(name), "resource": "*", "effect": "deny"} for name in deny]
    return rules + ENV_RULES


def _iso(ms: JsonValue) -> str:
    seconds = float(ms) / 1000 if isinstance(ms, (int, float)) else 0.0
    return datetime.fromtimestamp(seconds, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _model_id(ref: JsonValue) -> str:
    if isinstance(ref, dict) and isinstance(ref.get("id"), str) and isinstance(ref.get("providerID"), str):
        return f"{ref['providerID']}/{ref['id']}"
    return ""


def _model_ref(model: str) -> JsonObject:
    provider, _, model_id = model.partition("/")
    return {"id": model_id, "providerID": provider}


def shell_ended(shell: JsonValue) -> bool:
    """True if the shell command of ``GET /api/shell/{id}`` has ended: an end state or an exit code."""
    data = shell.get("data") if isinstance(shell, dict) else None
    if not isinstance(data, dict):
        return False
    for key in ("exitCode", "exit_code", "exit"):
        value = data.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            return True
    for key in ("status", "state"):
        value = data.get(key)
        if isinstance(value, str) and value.lower() in SHELL_END_STATES:
            return True
    return False


def mkdir_command(path: str) -> str:
    """The shell command that makes the folder ``path`` and its parents. ``shlex.quote`` keeps the path one word."""
    return f"mkdir -p -- {shlex.quote(path)}"


def remove_command(path: str) -> str:
    """The shell command that removes the folder ``path`` and its content."""
    return f"rm -rf -- {shlex.quote(path)}"


def _data(answer: JsonValue, where: str) -> JsonObject:
    data = answer.get("data") if isinstance(answer, dict) else None
    if not isinstance(data, dict):
        raise AgentUnavailableError(f"{where}: the answer of OpenCode has no data")
    return data


class RunningCommands:
    """The running command of each chat: chat ID -> command ID. Only in memory."""

    def __init__(self) -> None:
        self._commands: dict[str, str] = {}

    def get(self, session_id: str) -> str | None:
        return self._commands.get(session_id)

    def set(self, session_id: str, command: str) -> None:
        self._commands[session_id] = command

    def end(self, session_id: str, command: str | None = None) -> None:
        """Remove the entry of the session; with ``command``, only if it is still that command."""
        if command is None or self._commands.get(session_id) == command:
            self._commands.pop(session_id, None)


def _text_of(item: JsonObject) -> str:
    """The text parts of an assistant item of the context."""
    content = item.get("content")
    if not isinstance(content, list):
        return ""
    return "".join(str(part.get("text", "")) for part in content if isinstance(part, dict) and part.get("type") == "text")


def last_command(items: list[JsonValue]) -> str | None:
    """The command ID of the last user message of the context, or None for a message of another tool."""
    for item in reversed(items):
        if isinstance(item, dict) and item.get("type") == "user" and isinstance(item.get("id"), str):
            return command_id(str(item["id"]))
    return None


def reply_text(items: list[JsonValue], command: str) -> str:
    """The text of the assistant items after the user message of the command."""
    wanted = message_id(command)
    text, found = "", False
    for item in items:
        if not isinstance(item, dict):
            continue
        if item.get("type") == "user":
            found = item.get("id") == wanted
            text = ""
        elif found and item.get("type") == "assistant":
            text = _text_of(item) or text
    return text


# Items of the context that start a turn of the agent by themselves.
TRIGGERS = ("user", "synthetic")


def last_turn(items: list[JsonValue]) -> tuple[str | None, str, float | None]:
    """The last turn of the context: its command ID (None if no broker command started it), its text, and the end.

    A user message starts a turn. A synthetic item, e.g. the result of a background task, starts a turn only when
    no turn runs; else it goes into the running turn. A turn runs until an assistant item ends with a finish other
    than tool-calls. The end is the time of completion of the last assistant item in ms, or None.
    """
    command: str | None = None
    text, done, running = "", None, False
    for item in items:
        if not isinstance(item, dict):
            continue
        kind = item.get("type")
        if kind in TRIGGERS and (kind == "user" or not running):
            item_id = item.get("id")
            command = command_id(item_id) if kind == "user" and isinstance(item_id, str) else None
            text, done, running = "", None, True
        elif kind == "assistant":
            times = item.get("time") if isinstance(item.get("time"), dict) else {}
            completed = times.get("completed") if isinstance(times, dict) else None
            text = _text_of(item) or text
            done = completed if isinstance(completed, (int, float)) else None
            running = item.get("finish") == "tool-calls" or done is None
    return command, text, done


def background_result(session_id: str, text: str) -> JsonObject:
    return {"session": session_id, "kind": "background_result", "command_id": None, "text": text}


def _state(info: JsonObject) -> str:
    """``working`` while the last change of the session is busy, else ``idle``."""
    times = info.get("time")
    if isinstance(times, dict):
        busy, idle = times.get("busy"), times.get("idle")
        if isinstance(busy, (int, float)) and (not isinstance(idle, (int, float)) or busy > idle):
            return "working"
    return "idle"


def _meta(info: JsonObject) -> JsonObject:
    """The metadata of a chat at OpenCode."""
    metadata = info.get("metadata")
    return dict(metadata) if isinstance(metadata, dict) else {}


def _not_found(what: str) -> AgentError:
    return AgentError(404, messages.error_body("not_found", f"no such {what}"))


def _busy() -> AgentError:
    return AgentError(409, messages.error_body("busy", "a command runs"))


def _in_use() -> AgentError:
    return AgentError(409, messages.error_body("chat_in_use", "another session has the chat as its current chat"))


def valid_name(name: str) -> bool:
    """True for a folder name of a workspace: no ``/``, no first ``.``, no control character, not empty."""
    return bool(name) and "/" not in name and not name.startswith(".") and not any(
        ord(c) < 32 or ord(c) == 127 for c in name)


@dataclass(frozen=True)
class SessionData:
    """The data of a broker session in the metadata of its current chat (key ``session``)."""
    id: str
    client: str
    user_id: str
    tools: JsonObject
    instructions: str | None = None     # the instructions of the client, or None
    instructions_sent: bool = False     # the model of the current chat got the instructions
    last_command: str | None = None     # the ID of the last command of the session
    selected_at: float = 0.0            # the time (ms) when the chat became the current chat

    def to_json(self) -> JsonObject:
        body: JsonObject = {"id": self.id, "client": self.client, "user_id": self.user_id, "tools": self.tools,
                            "instructions_sent": self.instructions_sent, "selected_at": self.selected_at}
        if self.instructions is not None:
            body["instructions"] = self.instructions
        if self.last_command is not None:
            body["last_command"] = self.last_command
        return body


def session_data(meta: JsonObject) -> SessionData | None:
    """The session data of the metadata of a chat. None if the chat has none, e.g. a chat of another tool."""
    raw = meta.get(SESSION)
    if not isinstance(raw, dict):
        return None
    sid, client, user_id, tools = raw.get("id"), raw.get("client"), raw.get("user_id"), raw.get("tools")
    if not isinstance(sid, str) or not sid or not isinstance(client, str) or not client:
        return None
    if not isinstance(user_id, str) or not messages.is_user_id(value=user_id) or not isinstance(tools, dict):
        return None
    instructions, last, selected = raw.get("instructions"), raw.get("last_command"), raw.get("selected_at")
    return SessionData(id=sid, client=client, user_id=user_id, tools=tools,
                       instructions=instructions if isinstance(instructions, str) else None,
                       instructions_sent=raw.get("instructions_sent") is True,
                       last_command=last if isinstance(last, str) else None,
                       selected_at=float(selected) if isinstance(selected, (int, float)) else 0.0)


def _now_ms() -> float:
    return time.time() * 1000


class OpencodeProvider(AgentProvider):
    def __init__(self, agent: str, url: str, password: str, request_timeout: float, workspace_root: str,
                 reply_replay: float = 600.0, folder_wait: float = FOLDER_WAIT_S,
                 folder_poll: float = FOLDER_POLL_S, model_wait: float = MODEL_WAIT_S,
                 model_list_wait: float = MODEL_LIST_WAIT_S, model_poll: float = MODEL_POLL_S,
                 user_delete_wait: float = USER_DELETE_WAIT_S, interrupt_wait: float = INTERRUPT_WAIT_S, interrupt_poll: float = INTERRUPT_POLL_S):
        self._agent = agent
        self._url = URL(url.rstrip("/"))
        self._auth = BasicLogin(username="opencode", password=password).header()
        self._timeout = request_timeout
        self._root = workspace_root.rstrip("/") or "/"
        self._folder_wait = folder_wait
        self._folder_poll = folder_poll
        self._model_wait = model_wait
        self._model_list_wait = model_list_wait
        self._model_poll = model_poll
        self._user_delete_wait = user_delete_wait
        self._interrupt_wait = interrupt_wait
        self._interrupt_poll = interrupt_poll
        self._reply_replay = reply_replay
        self._session: aiohttp.ClientSession | None = None
        self._started = time.monotonic()
        self._running = RunningCommands()
        # The time (ms) of the last background result that a stream got, for each chat. Only in memory.
        self._background_sent: dict[str, float] = {}
        # The current chat of each session: session ID -> chat ID. Only in memory; made again from GET /api/session.
        self._current: dict[str, str] = {}
        self._indexed = False
        # The number of the starts and the ends of the locked changes. A list that overlaps a change does not
        # replace the index: its snapshot can be older than the change.
        self._changes = 0
        # Chats that still have the data of a session that has another current chat, e.g. after a failed write.
        # The next locked change removes the data.
        self._losers: set[str] = set()
        # The chats in ``_losers`` whose failed write has a WARNING in the log: one WARNING until the write works.
        self._warned: set[str] = set()
        # The IDs of deleted sessions that a chat can still carry after a failed write. A snapshot never makes such
        # a session again. An ID leaves the set when no chat carries it any more.
        self._deleted: set[str] = set()
        # The ID of the last command of each session, also if OpenCode did not store it.
        self._last_commands: dict[str, str] = {}
        # The open session streams of each session: a change of the chat moves them to the new chat.
        self._streams: dict[str, set[OpencodeStream]] = {}
        # One change of the sessions and the chats at a time: the session data moves between chats.
        self._lock = asyncio.Lock()

    @property
    def agent(self) -> str:
        return self._agent

    def _http(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(headers={"Authorization": self._auth})
        return self._session

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()

    async def _request(self, method: str, path: str, body: JsonObject | None = None,
                       params: dict[str, str] | None = None) -> tuple[int, bytes]:
        """The status and the body of one request. Raise AgentUnavailableError if OpenCode is not reachable."""
        try:
            async with self._http().request(method, self._url.with_path(path), json=body, params=params,
                                            timeout=aiohttp.ClientTimeout(total=self._timeout)) as answer:
                return answer.status, await answer.read()
        except (aiohttp.ClientError, OSError, TimeoutError) as exc:
            raise AgentUnavailableError(f"{self._agent}: {method} {path}: OpenCode is not reachable: {exc}") from None

    async def _call(self, method: str, path: str, body: JsonObject | None = None,
                    params: dict[str, str] | None = None) -> JsonValue:
        status, raw = await self._request(method, path, body, params)
        text = raw[:300].decode("utf-8", "replace")
        if status == 404:
            raise _not_found("session or chat")
        if status == 409:
            raise AgentError(409, messages.error_body("busy", text))
        if status == 400:
            raise AgentError(400, messages.error_body("bad_request", text))
        if status >= 300:
            raise AgentUnavailableError(f"{self._agent}: {method} {path}: OpenCode answered {status}: {text}")
        try:
            value: JsonValue = json.loads(raw) if raw else None
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise AgentUnavailableError(f"{self._agent}: {method} {path}: the answer is not JSON") from None
        return value

    # --- workspace folders ----------------------------------------------------------------

    async def _folder_exists(self, path: str) -> bool:
        """``GET /api/fs/list``: 200 means that the folder exists, 404 that it does not. Each other answer is an error."""
        status, raw = await self._request("GET", "/api/fs/list", params={"path": path})
        if status == 200:
            return True
        if status == 404:
            return False
        text = raw[:300].decode("utf-8", "replace")
        raise AgentUnavailableError(f"{self._agent}: GET /api/fs/list: OpenCode answered {status}: {text}")

    async def _change_folder(self, path: str, command: str, exists: bool, wait: float) -> str | None:
        """Run a shell command in the container of OpenCode with ``POST /api/shell``. Wait for its effect or its end.

        The effect: the folder ``path`` exists, or it does not exist. Give None for the effect, else the output of
        the command.
        """
        started = await self._call("POST", "/api/shell", {"command": command})
        shell = started.get("data") if isinstance(started, dict) else None
        shell_id = shell.get("id") if isinstance(shell, dict) else None
        ended = False
        end = time.monotonic() + wait
        while True:
            if await self._folder_exists(path) is exists:
                return None
            if ended or time.monotonic() >= end:
                break
            if isinstance(shell_id, str) and shell_id:
                try:
                    ended = shell_ended(await self._call("GET", f"/api/shell/{quote(shell_id, safe='')}"))
                except AgentError as exc:       # no state: the check of the folder decides
                    log.debug("%s: no state of the shell command %s: %s", self._agent, shell_id, exc)
                    shell_id = None
            if not ended:
                await asyncio.sleep(self._folder_poll)
        output = ""
        if isinstance(shell_id, str) and shell_id:
            status, raw = await self._request("GET", f"/api/shell/{quote(shell_id, safe='')}/output")
            output = raw[:300].decode("utf-8", "replace") if status == 200 else f"(status {status})"
        return output or "no output"

    async def _ensure_folder(self, path: str, create: bool) -> bool:
        """True if the folder exists. With ``create``, make it and its parents first if it is missing."""
        if await self._folder_exists(path):
            return True
        if not create:
            return False
        output = await self._change_folder(path=path, command=mkdir_command(path), exists=True, wait=self._folder_wait)
        if output is not None:
            log.warning("%s: mkdir did not make the folder %s: %s", self._agent, path, output)
        return output is None

    # --- status and configuration ------------------------------------------------------

    async def status(self) -> JsonObject:
        sessions = await self.list_sessions()
        open_sessions = sum(1 for s in sessions if s.get("state") == "working")
        return {"uptime_s": int(time.monotonic() - self._started), "version": "", "open_sessions": open_sessions}

    async def get_config(self) -> JsonObject:
        return {"values": []}

    async def get_config_value(self, key: str) -> JsonObject:
        raise AgentError(404, messages.error_body("not_found", "the agent opencode has no configuration key"))

    async def set_config(self, key: str, value: JsonValue) -> JsonObject:
        raise AgentError(404, messages.error_body("not_found", "the agent opencode has no configuration key"))

    # --- settings ------------------------------------------------------------------------

    async def _models(self) -> tuple[list[JsonValue], str]:
        listed = await self._call("GET", "/api/model")
        items = listed.get("data") if isinstance(listed, dict) else None
        models: list[JsonValue] = []
        for item in items if isinstance(items, list) else []:
            if isinstance(item, dict):
                model = _model_id(item)
                name = item.get("name")
                if model:
                    models.append({"id": model, "name": name if isinstance(name, str) else model})
        default = await self._call("GET", "/api/model/default")
        chosen = _model_id(default.get("data") if isinstance(default, dict) else None)
        ids = [m["id"] for m in models if isinstance(m, dict)]
        if chosen not in ids:
            chosen = str(ids[0]) if ids else ""
        return models, chosen

    async def _models_until(self, done: Callable[[list[JsonValue]], bool], wait: float) -> tuple[list[JsonValue], str]:
        """Ask GET /api/model again until ``done`` is true for the list or the wait ends. Give the last answer."""
        end = time.monotonic() + wait
        while True:
            models, default = await self._models()
            if done(models) or time.monotonic() >= end:
                return models, default
            await asyncio.sleep(self._model_poll)

    async def list_models(self) -> JsonObject:
        models, default = await self._models_until(bool, self._model_list_wait)
        if not default:
            raise AgentUnavailableError(f"{self._agent}: OpenCode has no model")
        return {"models": models, "default": default}

    async def list_efforts(self) -> JsonObject:
        return {"efforts": [EFFORT], "default": EFFORT}

    async def _check(self, model: str | None, effort: str | None) -> None:
        if effort is not None and effort != EFFORT:
            raise AgentError(400, messages.error_body("invalid_setting", f"the agent opencode has only the effort {EFFORT}"))
        if model is not None and not await self._model_listed(model):
            raise AgentError(400, messages.error_body("invalid_setting", f"the model {model} is not in GET /models"))

    async def _model_listed(self, model: str) -> bool:
        """True if GET /api/model lists the model. Ask again until the wait ends: the list can be partial."""
        def listed(models: list[JsonValue]) -> bool:
            return model in [m.get("id") for m in models if isinstance(m, dict)]
        models, _ = await self._models_until(listed, self._model_wait)
        return listed(models)

    # --- chats and their folders -------------------------------------------------------------

    def _folder(self, user_id: str, workspace: str) -> tuple[str, str]:
        """The relative form and the folder of a workspace of a user. Only one folder below the user root."""
        name = workspace[2:] if workspace.startswith("./") else workspace.removeprefix("/")
        if not valid_name(name) or not messages.is_user_id(value=user_id):
            raise AgentError(400, messages.error_body(
                "bad_request", "the workspace must be one folder below the user root"))
        prefix = "" if self._root == "/" else self._root
        return name, f"{prefix}/{user_id}/{name}"

    def _user_root(self, user_id: str) -> str:
        """The folder of the workspaces of a user."""
        if self._root == "/" or not messages.is_user_id(value=user_id):
            raise AgentUnavailableError(f"{self._agent}: no folder of the user {user_id} below {self._root}")
        return f"{self._root}/{user_id}"

    async def list_workspaces(self, user_id: str) -> list[str]:
        status, raw = await self._request("GET", "/api/fs/list", params={"path": self._user_root(user_id=user_id)})
        if status == 404:
            return []
        try:
            answer: JsonValue = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            answer = None
        entries = answer.get("data") if isinstance(answer, dict) else None
        if status != 200 or not isinstance(entries, list):
            raise AgentUnavailableError(f"{self._agent}: GET /api/fs/list: OpenCode answered {status} with no list")
        # The path of an entry is relative to the folder of the server: its last part is the name.
        names = {str(entry.get("path")).rstrip("/").rpartition("/")[2] for entry in entries
                 if isinstance(entry, dict) and entry.get("type") == "directory"}
        return sorted(name for name in names if valid_name(name))

    def _place(self, info: JsonObject) -> tuple[str, str] | None:
        """The user and the workspace of a chat, from its folder ``<root>/<user>/<workspace>``. None for another folder."""
        location = info.get("location")
        path = location.get("directory") if isinstance(location, dict) else None
        prefix = "/" if self._root == "/" else self._root + "/"
        if not isinstance(path, str) or not path.startswith(prefix):
            return None
        parts = path[len(prefix):].split("/")
        if len(parts) != 2 or not messages.is_user_id(value=parts[0]) or not valid_name(parts[1]):
            return None
        return parts[0], parts[1]

    def _owner(self, info: JsonObject, current: dict[str, str] | None = None) -> str | None:
        """The ID of the session that has the chat as its current chat, or None.

        The metadata of the chat names the session. ``current`` (default: the index) decides only when it gives
        another chat for that session: then the chat has old data of the session.
        """
        data = session_data(meta=_meta(info))
        if data is None or data.id in self._deleted:
            return None
        chosen = (self._current if current is None else current).get(data.id)
        return data.id if chosen is None or chosen == info.get("id") else None

    def _chat_body(self, info: JsonObject, current: dict[str, str] | None = None) -> JsonObject | None:
        """The ``Chat`` of a session of OpenCode. None for a session of OpenCode outside the folder of a user.

        Raise MessageError if the chat does not agree with the schema.
        """
        place = self._place(info=info)
        if place is None:
            return None
        location = info.get("location")
        path = location.get("directory") if isinstance(location, dict) else None
        times = info.get("time") if isinstance(info.get("time"), dict) else {}
        when = times if isinstance(times, dict) else {}
        title = info.get("title")
        body: JsonObject = {
            "id": str(info.get("id")), "agent": self._agent, "user_id": place[0], "workspace": place[1],
            "workspace_path": str(path), "model": _model_id(info.get("model")) or "unknown", "effort": EFFORT,
            "title": title if isinstance(title, str) and title else None,
            "created_at": _iso(when.get("created")), "last_modified": _iso(when.get("updated") or when.get("created")),
            "session": self._owner(info=info, current=current),
        }
        return messages.validate("Chat", body)

    def _session_body(self, info: JsonObject, data: SessionData, current: dict[str, str] | None = None) -> JsonObject:
        chat = self._chat_body(info=info, current=current)
        if chat is None:
            raise AgentUnavailableError(f"{self._agent}: the chat of the session {data.id} is not in a folder of a user")
        return messages.validate("Session", {
            "id": data.id, "agent": self._agent, "client": data.client, "user_id": data.user_id, "state": _state(info),
            "tools": data.tools, "chat": chat})

    async def _list_all(self) -> list[JsonObject]:
        """Each session of OpenCode, all pages, without the child sessions.

        Raise AgentUnavailableError if OpenCode gives more than PAGE_COUNT_MAX pages: a part of the list is not a list.
        """
        items: list[JsonObject] = []
        params = {"limit": str(PAGE_LIMIT)}
        for _ in range(PAGE_COUNT_MAX):
            answer = await self._call("GET", "/api/session", params=params)
            data = answer.get("data") if isinstance(answer, dict) else None
            items += [item for item in (data if isinstance(data, list) else [])
                      if isinstance(item, dict) and not item.get("parentID")]
            cursor = answer.get("cursor") if isinstance(answer, dict) else None
            following = cursor.get("next") if isinstance(cursor, dict) else None
            if not isinstance(following, str) or not following:
                return items
            params = {"limit": str(PAGE_LIMIT), "cursor": following}
        raise AgentUnavailableError(f"{self._agent}: GET /api/session gives more than {PAGE_COUNT_MAX} pages")

    async def _all_chats(self) -> tuple[list[JsonObject], dict[str, str]]:
        """Each session of OpenCode and the current chat of each broker session in this snapshot.

        The snapshot replaces the index only if no locked change started or ended during the list.
        """
        before = self._changes
        items = await self._list_all()
        current, losers, carried = self._snapshot(items=items)
        if self._changes == before:
            self._current = current
            self._losers |= losers
            self._deleted &= carried
            self._indexed = True
        return items, current

    def _snapshot(self, items: list[JsonObject]) -> tuple[dict[str, str], set[str], set[str]]:
        """The current chat of each session, the chats with old session data, and the session IDs that chats carry.

        Two chats with the data of one session can stay after a failure between the two writes of a change of the
        chat: the chat that became the current chat last wins. Each chat with the data of a deleted session has old
        session data.
        """
        chosen: dict[str, tuple[float, str]] = {}
        carriers: list[tuple[str, str]] = []
        for item in items:
            data = session_data(meta=_meta(item))
            if data is None or self._place(info=item) is None:
                continue
            carriers.append((data.id, str(item.get("id"))))
            if data.id in self._deleted:
                continue
            if data.id not in chosen or chosen[data.id][0] <= data.selected_at:
                chosen[data.id] = (data.selected_at, str(item.get("id")))
        current = {sid: chat for sid, (_, chat) in chosen.items()}
        return (current, {chat for sid, chat in carriers if current.get(sid) != chat},
                {sid for sid, _ in carriers})

    def _changed(self) -> None:
        """Mark the start, the end and each write of the index of a locked change.

        A list that overlaps a mark does not replace the index: its snapshot can be older than the change.
        """
        self._changes += 1

    async def _release_losers(self) -> None:
        """Remove old session data from the chats of ``_losers``. Keep a chat for later if the write fails."""
        for chat_id in list(self._losers):
            try:
                info = await self._info(chat_id)
                data = session_data(meta=_meta(info))
                if data is not None and (data.id in self._deleted or self._current.get(data.id) != chat_id):
                    await self._release_chat(info=info)
            except (AgentError, AgentUnavailableError) as exc:
                if not isinstance(exc, AgentError) or exc.status != 404:
                    if chat_id not in self._warned:
                        log.warning("%s: the old session data of the chat %s stays: %s", self._agent, chat_id, exc)
                        self._warned.add(chat_id)
                    continue
            self._losers.discard(chat_id)
            self._warned.discard(chat_id)

    async def _complete[T](self, work: Coroutine[object, object, T]) -> T:
        """Run a change to its end, also if the request is cancelled, e.g. by a client that goes away.

        A change that stops between its writes leaves the session on a new chat with streams on the old chat.
        """
        task = asyncio.ensure_future(work)
        # The result of a task whose caller was cancelled: read it, so that no error stays unread.
        task.add_done_callback(lambda done: done.cancelled() or done.exception())
        return await asyncio.shield(task)

    async def _begin_change(self) -> None:
        """The start of a locked change: the index is known and has no chat with old session data."""
        self._changed()
        if not self._indexed:
            await self._all_chats()
        if self._losers:
            await self._release_losers()

    async def _info(self, chat_id: str) -> JsonObject:
        return _data(await self._call("GET", f"/api/session/{quote(chat_id, safe='')}"), f"{self._agent}: chat")

    async def _find(self, session_id: str) -> tuple[JsonObject, SessionData]:
        """The current chat of a session and the data of the session. Make the index again if it does not know it."""
        for attempt in range(2):
            chat_id = self._current.get(session_id)
            if chat_id is not None:
                try:
                    info = await self._info(chat_id)
                except AgentError as exc:
                    if exc.status != 404:
                        raise
                else:
                    data = session_data(meta=_meta(info))
                    if data is not None and data.id == session_id:
                        return info, data
            if attempt == 0:
                await self._all_chats()
        raise _not_found("session")

    async def _own_chat(self, chat_id: str, user_id: str) -> JsonObject:
        """An existing chat of the user. A chat that does not exist and a chat of another user give the same 404."""
        try:
            info = await self._info(chat_id)
        except AgentError as exc:
            if exc.status == 404:
                raise _not_found("chat") from None
            raise
        place = self._place(info=info)
        if place is None or place[0] != user_id or info.get("parentID"):
            raise _not_found("chat")
        return info

    async def _apply_tools(self, info: JsonObject, tools: JsonObject) -> None:
        """Give an existing chat the permission rules of the tool policy of the session.

        The provider reads the rules again after the change. If the chat does not have them, it refuses the chat
        with ``unsupported_tools``: a session never runs with more tools than its policy allows.
        """
        rules = permission_rules(tools)
        if info.get("permissions") == rules:
            return
        chat_id = str(info.get("id"))
        refused = AgentError(400, messages.error_body(
            "unsupported_tools", "the tool policy of the session cannot be applied to this chat"))
        try:
            await self._call("PATCH", f"/api/session/{quote(chat_id, safe='')}", {"permissions": rules})
        except AgentError as exc:
            if exc.status == 400:
                raise refused from None
            raise
        if (await self._info(chat_id)).get("permissions") != rules:
            log.warning("%s: OpenCode did not apply the permission rules to the chat %s", self._agent, chat_id)
            raise refused

    async def _set_meta(self, chat_id: str, meta: JsonObject) -> None:
        await self._call("PATCH", f"/api/session/{quote(chat_id, safe='')}", {"metadata": meta})

    async def _new_chat_folder(self, user_id: str, request: JsonObject) -> tuple[str, str]:
        """Check the settings and the folder of a new chat. With ``force``, make the folder. Give the name and the path."""
        effort = request.get("effort")
        name, path = self._folder(user_id=user_id, workspace=str(request["workspace"]))
        await self._check(str(request["model"]), str(effort) if effort is not None else None)
        # OpenCode accepts a chat in a folder that does not exist, but its prompts then fail.
        if not await self._ensure_folder(path, request.get("force") is True):
            raise AgentError(404, messages.error_body("workspace_not_found", f"no folder {name} of the user {user_id}"))
        return name, path

    async def _create_chat(self, path: str, model: str, data: SessionData) -> str:
        """A new chat in the folder ``path`` with the data of the session. Give its ID."""
        body: JsonObject = {"location": {"directory": path}, "model": _model_ref(model),
                            "permissions": permission_rules(data.tools), "metadata": {SESSION: data.to_json()}}
        created = _data(await self._call("POST", "/api/session", body), f"{self._agent}: create chat")
        log.info("Chat %s created in %s with %s for the session %s", created.get("id"), path, model, data.id)
        return str(created.get("id"))

    async def _take_chat(self, info: JsonObject, data: SessionData) -> None:
        """Make an existing chat the current chat of the session ``data``. Refuse a chat of another session."""
        owner = self._owner(info=info)
        if owner is not None and owner != data.id:
            raise _in_use()
        await self._apply_tools(info=info, tools=data.tools)
        await self._set_meta(str(info.get("id")), {**_meta(info), SESSION: data.to_json()})
        # A running command of the chat belongs to the session before.
        self._running.end(str(info.get("id")))

    async def _release_chat(self, info: JsonObject) -> None:
        """Remove the session data from the metadata of a chat.

        The key gets the value null: OpenCode can replace the metadata or merge it with the new keys.
        """
        await self._set_meta(str(info.get("id")), {**_meta(info), SESSION: None})

    # --- sessions ------------------------------------------------------------------------

    async def create_session(self, request: JsonObject) -> JsonObject:
        user_id = str(request["user_id"])
        raw_tools = request.get("tools")
        tools = raw_tools if isinstance(raw_tools, dict) else {"allow": None, "deny": []}
        instructions = request.get("instructions")
        data = SessionData(id=SESSION_PREFIX + uuid.uuid4().hex, client=str(request["client"]), user_id=user_id, tools=tools,
                           instructions=instructions if isinstance(instructions, str) else None,
                           selected_at=_now_ms())
        place = None if "chat" in request else await self._new_chat_folder(user_id=user_id, request=request)
        return await self._complete(self._create(request=request, data=data, place=place))

    async def _create(self, request: JsonObject, data: SessionData, place: tuple[str, str] | None) -> JsonObject:
        async with self._lock:
            await self._begin_change()
            try:
                if place is None:
                    info = await self._own_chat(chat_id=str(request["chat"]), user_id=data.user_id)
                    await self._take_chat(info=info, data=data)
                    chat_id = str(info.get("id"))
                else:
                    chat_id = await self._create_chat(path=place[1], model=str(request["model"]), data=data)
                self._current[data.id] = chat_id
                self._changed()
            finally:
                self._changed()
            log.info("Session %s of %s created with the chat %s", data.id, data.user_id, chat_id)
            return self._session_body(info=await self._info(chat_id), data=data)

    async def list_sessions(self) -> list[JsonObject]:
        items, current = await self._all_chats()
        chats = {str(item.get("id")): item for item in items}
        sessions: list[JsonObject] = []
        for session_id, chat_id in current.items():
            data = session_data(meta=_meta(chats[chat_id]))
            if data is None:
                continue
            try:
                sessions.append(self._session_body(info=chats[chat_id], data=data, current=current))
            except (MessageError, AgentUnavailableError) as exc:
                log.warning("%s: the session %s is not listed: %s", self._agent, session_id, exc)
        return sessions

    async def list_chats(self, user_id: str) -> list[JsonObject]:
        items, current = await self._all_chats()
        chats: list[JsonObject] = []
        for item in items:
            try:
                body = self._chat_body(info=item, current=current)
            except MessageError as exc:
                log.warning("%s: the chat %s is not listed: %s", self._agent, item.get("id"), exc.summary)
                continue
            if body is not None and body.get("user_id") == user_id:
                chats.append(body)
        return chats

    async def get_session(self, session_id: str) -> JsonObject:
        info, data = await self._find(session_id=session_id)
        return self._session_body(info=info, data=data)

    async def delete_session(self, session_id: str) -> None:
        """Stop the command that runs, then remove the session data from each chat that has it."""
        await self._complete(self._delete_session(session_id=session_id))

    async def _delete_session(self, session_id: str) -> None:
        async with self._lock:
            await self._begin_change()
            try:
                info, _ = await self._find(session_id=session_id)
                current = str(info.get("id"))
                if _state(info) == "working":
                    info = await self._stop_turn(session_id=session_id, chat_id=current)
                await self._release_chat(info=info)
                # From now on no snapshot makes the session again, also if a chat still carries its data.
                self._deleted.add(session_id)
                self._current.pop(session_id, None)
                self._changed()
                self._last_commands.pop(session_id, None)
                self._running.end(current)
                # Other chats with old data of the session: else a list makes the deleted session again.
                items, _ = await self._all_chats()
                for item in items:
                    data = session_data(meta=_meta(item))
                    if data is not None and data.id == session_id and str(item.get("id")) != current:
                        self._losers.add(str(item.get("id")))
                await self._release_losers()
            finally:
                self._changed()
        # The agent closes the session stream of a deleted session.
        for stream in self._streams.pop(session_id, set()):
            stream.finish()

    async def select_chat(self, session_id: str, request: JsonObject) -> JsonObject:
        info, data = await self._find(session_id=session_id)
        if _state(info) == "working":
            raise _busy()
        place = None if "chat" in request else await self._new_chat_folder(user_id=data.user_id, request=request)
        return await self._complete(self._select(session_id=session_id, request=request, place=place))

    async def _stop_turn(self, session_id: str, chat_id: str) -> JsonObject:
        """Interrupt the turn of a chat and wait up to INTERRUPT_WAIT for its end. Give the chat after the end.

        The open streams of the session give ``notice`` ``command_dropped`` for the running command, if they did not
        give its end yet. Raise AgentUnavailableError if the interrupt fails or the turn does not end.
        """
        try:
            await self._call("POST", f"/api/session/{quote(chat_id, safe='')}/interrupt")
        except AgentError as exc:
            raise AgentUnavailableError(f"{self._agent}: the interrupt of the chat {chat_id} failed: {exc}") from None
        end = time.monotonic() + self._interrupt_wait
        while True:
            info = await self._info(chat_id)
            if _state(info) != "working":
                break
            if time.monotonic() >= end:
                raise AgentUnavailableError(
                    f"{self._agent}: the turn of the chat {chat_id} did not end in {self._interrupt_wait} s")
            await asyncio.sleep(self._interrupt_poll)
        command = self._running.get(chat_id)
        if command is not None:
            for stream in self._streams.get(session_id, set()):
                stream.drop(command=command)
            self._running.end(chat_id, command)
        return info

    async def _select(self, session_id: str, request: JsonObject, place: tuple[str, str] | None) -> JsonObject:
        async with self._lock:
            await self._begin_change()
            try:
                info, data = await self._find(session_id=session_id)
                if _state(info) == "working":
                    raise _busy()
                old_id = str(info.get("id"))
                if place is None and request["chat"] == old_id:
                    return self._session_body(info=info, data=data)
                # The model of the new current chat did not get the instructions of the session.
                moved = replace(data, instructions_sent=False, selected_at=_now_ms())
                if place is None:
                    target = await self._own_chat(chat_id=str(request["chat"]), user_id=data.user_id)
                    await self._take_chat(info=target, data=moved)
                    chat_id = str(target.get("id"))
                else:
                    chat_id = await self._create_chat(path=place[1], model=str(request["model"]), data=moved)
                # The new chat has the data now: the change is done, also if the next write fails.
                self._current[session_id] = chat_id
                self._changed()
                self._running.end(old_id)
                try:
                    await self._release_chat(info=info)
                except (AgentError, AgentUnavailableError) as exc:
                    log.warning("%s: session %s: the chat %s keeps old session data for now: %s",
                                self._agent, session_id, old_id, exc)
                    self._losers.add(old_id)
                new_info = await self._info(chat_id)
                body = self._session_body(info=new_info, data=moved)
                log.info("Session %s: the current chat is now %s (before: %s)", session_id, chat_id, old_id)
            finally:
                self._changed()
        self._switch_streams(session_id=session_id, chat_id=chat_id, body=body)
        return body

    def _switch_streams(self, session_id: str, chat_id: str, body: JsonObject) -> None:
        """Move each open stream of the session to its new current chat. ``body`` is the ``Session``."""
        chat, state = body.get("chat"), body.get("state")
        if not isinstance(chat, dict) or not isinstance(state, str):
            return
        for stream in self._streams.get(session_id, set()):
            stream.switch(chat_id=chat_id, chat=chat, state=state)

    async def delete_chat(self, chat_id: str) -> None:
        async with self._lock:
            await self._begin_change()
            try:
                try:
                    info = await self._info(chat_id)
                except AgentError as exc:
                    if exc.status == 404:
                        raise _not_found("chat") from None
                    raise
                # Only a chat of a user: no child session, no session of OpenCode in another folder.
                if self._place(info=info) is None or info.get("parentID"):
                    raise _not_found("chat")
                if self._owner(info=info) is not None:
                    raise _in_use()
                await self._call("DELETE", f"/api/session/{quote(chat_id, safe='')}")
                self._running.end(chat_id)
                self._background_sent.pop(chat_id, None)
                self._losers.discard(chat_id)
            finally:
                self._changed()

    async def delete_user(self, user_id: str) -> None:
        """Delete the sessions, then the chats, then the folder of the user."""
        root = self._user_root(user_id=user_id)
        items, current = await self._all_chats()
        chats = [str(item.get("id")) for item in items if (self._place(info=item) or ("", ""))[0] == user_id]
        for session_id in [session for session, chat in current.items() if chat in chats]:
            await self._unless_missing(self.delete_session(session_id))
        for chat_id in chats:
            await self._unless_missing(self.delete_chat(chat_id=chat_id))
        if await self._folder_exists(root):
            output = await self._change_folder(path=root, command=remove_command(root), exists=False,
                                               wait=self._user_delete_wait)
            if output is not None:
                raise AgentUnavailableError(f"{self._agent}: the folder of the user {user_id} is not removed: {output}")
        log.info("The sessions, the chats and the folder of the user %s are deleted", user_id)

    async def _unless_missing(self, work: Coroutine[object, object, None]) -> None:
        """Run a deletion. A session or a chat that does not exist is no error."""
        try:
            await work
        except AgentError as exc:
            if exc.status != 404:
                raise

    async def set_session_settings(self, session_id: str, request: JsonObject) -> JsonObject:
        model = request.get("model")
        effort = request.get("effort")
        await self._check(str(model) if model is not None else None, str(effort) if effort is not None else None)
        async with self._lock:
            await self._begin_change()
            try:
                info, data = await self._find(session_id=session_id)
                if _state(info) == "working":
                    raise _busy()
                chat_id = str(info.get("id"))
                if model is not None:
                    await self._call("POST", f"/api/session/{quote(chat_id, safe='')}/model",
                                     {"model": _model_ref(str(model))})
                instructions = request.get("instructions")
                if isinstance(instructions, str) and instructions != (data.instructions or ""):
                    data = replace(data, instructions=instructions, instructions_sent=False)
                    await self._set_meta(chat_id, {**_meta(info), SESSION: data.to_json()})
            finally:
                self._changed()
            return self._session_body(info=await self._info(chat_id), data=data)

    async def send_command(self, session_id: str, request: JsonObject) -> JsonObject:
        command = str(request["id"])
        async with self._lock:
            await self._begin_change()
            try:
                return await self._send(session_id=session_id, command=command, request=request)
            finally:
                self._changed()

    async def _send(self, session_id: str, command: str, request: JsonObject) -> JsonObject:
        info, data = await self._find(session_id=session_id)
        if command in (data.last_command, self._last_commands.get(session_id)):
            return {"id": command, "status": "duplicate"}
        if _state(info) == "working":
            raise _busy()
        chat_id = str(info.get("id"))
        message = message_id(command)
        # OpenCode has no system prompt for one session. The instructions of the client go in front of the
        # first command of the session in a chat, and again after a change of the instructions.
        instructions = data.instructions
        pending = bool(instructions and instructions.strip()) and not data.instructions_sent
        text = f"{instructions}\n\n{request['text']}" if pending else str(request["text"])
        # Before the prompt: a session stream can open before OpenCode delivers the command.
        self._running.set(chat_id, command)
        try:
            await self._call("POST", f"/api/session/{quote(chat_id, safe='')}/prompt", {"id": message, "text": text})
        except AgentError as exc:
            if exc.status == 409:       # the same message ID: the command exists
                return {"id": command, "status": "duplicate"}
            self._running.end(chat_id, command)
            raise
        except AgentUnavailableError:
            self._running.end(chat_id, command)
            raise
        # The ID of the last command stays with the session: a change of the chat keeps the duplicate check.
        # The prompt runs: a failed write of the metadata does not refuse the command. The memory keeps the ID.
        self._last_commands[session_id] = command
        sent = replace(data, last_command=command, instructions_sent=data.instructions_sent or pending)
        try:
            await self._set_meta(chat_id, {**_meta(info), SESSION: sent.to_json()})
        except (AgentError, AgentUnavailableError) as exc:
            log.warning("%s: session %s: the command %s runs, but its ID is not stored at OpenCode: %s",
                        self._agent, session_id, command, exc)
        return {"id": command, "status": "accepted"}

    async def interrupt(self, session_id: str) -> JsonObject:
        info, _ = await self._find(session_id=session_id)
        chat_id = quote(str(info.get("id")), safe="")
        await self._call("POST", f"/api/session/{chat_id}/interrupt")
        return {"session_state": _state(await self._info(str(info.get("id"))))}

    # --- streams -------------------------------------------------------------------------

    async def _context(self, chat_id: str) -> list[JsonValue]:
        """The items of the context of a chat: the user messages and the replies."""
        context = await self._call("GET", f"/api/session/{quote(chat_id, safe='')}/context")
        items = context.get("data") if isinstance(context, dict) else None
        return items if isinstance(items, list) else []

    def _last_reply(self, session_id: str, chat_id: str, items: list[JsonValue], since: float) -> Event | None:
        """The reply or the background result of the last turn of the chat, for the start of a stream.

        Only a turn that ended not more than REPLY_REPLAY ago, and after the chat became the current chat of the
        session: a turn of another session does not come again. A background result only if no stream got it.
        """
        command, text, done = last_turn(items)
        if done is None or time.time() - done / 1000 > self._reply_replay or done < since:
            return None
        if command is not None:
            return ("reply", {"session": session_id, "command_id": command, "message": text})
        if text.strip() and self._background_sent.get(chat_id, 0.0) < done:
            return ("notice", background_result(session_id, text))
        return None

    async def open_session_stream(self, session_id: str) -> UpstreamStream:
        info, data = await self._find(session_id=session_id)
        chat_id = str(info.get("id"))
        state = _state(info)
        first: list[Event] = [("state", {"session": session_id, "state": state})]
        items = await self._context(chat_id)
        replay = self._last_reply(session_id=session_id, chat_id=chat_id, items=items, since=data.selected_at)
        if replay is not None:
            first.append(replay)
        running = self._running.get(chat_id)
        if state == "idle" and replay is not None and replay[1].get("command_id") == running:
            self._running.end(chat_id, running)   # the command ended before the stream; the replay gives its reply
        elif state == "working" and running is None:
            # E.g. after a restart of the broker during the command. Only a command of this session.
            command = last_command(items)
            if command is not None and command in (data.last_command, self._last_commands.get(session_id)):
                self._running.set(chat_id, command)
        response = await self._open_events()
        stream = OpencodeStream(response=response, session_id=session_id, chat_id=chat_id, first=first,
                                label=f"{self._agent} session {session_id}", running=self._running,
                                context=self._context, background_sent=self._background_sent,
                                on_close=self._forget_stream)
        self._streams.setdefault(session_id, set()).add(stream)
        # A change of the chat during the start of the stream: the stream follows the new chat.
        current = self._current.get(session_id)
        if current is not None and current != chat_id:
            try:
                now, now_data = await self._find(session_id=session_id)
                self._switch_streams(session_id=session_id, chat_id=str(now.get("id")),
                                     body=self._session_body(info=now, data=now_data))
            except (AgentError, AgentUnavailableError):
                await stream.close()
                raise
        return stream

    def _forget_stream(self, stream: OpencodeStream) -> None:
        for session_id, streams in list(self._streams.items()):
            streams.discard(stream)
            if not streams:
                del self._streams[session_id]

    async def open_agent_stream(self) -> UpstreamStream:
        return OpencodeStream(response=await self._open_events(), session_id=None, chat_id=None, first=[],
                              label=f"{self._agent} agent stream")

    async def _open_events(self) -> aiohttp.ClientResponse:
        try:
            response = await self._http().get(self._url.with_path("/api/event"),
                                              headers={"Accept": "text/event-stream"},
                                              timeout=aiohttp.ClientTimeout(total=None, sock_connect=self._timeout))
        except (aiohttp.ClientError, OSError, TimeoutError) as exc:
            raise AgentUnavailableError(f"{self._agent}: the event stream of OpenCode is not reachable: {exc}") from None
        if response.status != 200:
            response.close()
            raise AgentUnavailableError(f"{self._agent}: the event stream of OpenCode answered {response.status}")
        return response


class OpencodeStream(UpstreamStream):
    """The events of one broker session from the event stream of OpenCode, as events of the agent API.

    The stream follows the current chat of the session: ``switch`` moves it to a new chat and gives the ``chat``
    event. ``finish`` ends it, e.g. after the deletion of the session. With no session (the agent stream), the
    stream gives no event: OpenCode has no lifecycle or log events for it.
    """

    def __init__(self, response: aiohttp.ClientResponse, session_id: str | None, chat_id: str | None,
                 first: list[Event], label: str, running: RunningCommands | None = None,
                 context: Callable[[str], Awaitable[list[JsonValue]]] | None = None,
                 background_sent: dict[str, float] | None = None,
                 on_close: Callable[[OpencodeStream], None] | None = None):
        self._response = response
        self._session = session_id
        self._chat = chat_id
        self._pending: deque[Event] = deque(first)
        # The last state that the stream gives or has in its queue.
        self._state = next((str(body.get("state")) for name, body in reversed(first) if name == "state"), "")
        self.label = label
        self._running = running if running is not None else RunningCommands()
        self._context = context
        self._background_sent = background_sent if background_sent is not None else {}
        self._on_close = on_close
        self._wake = asyncio.Event()
        self._ended = False
        self._command: str | None = None    # the command of the running turn, from inbox.delivered
        self._text = ""                     # the last text of the running turn
        self._retrying = False              # a retry is scheduled, and the model gave no output since

    def switch(self, chat_id: str, chat: JsonObject, state: str) -> None:
        """Follow the new current chat of the session. The next event is ``chat`` with it.

        Then ``state`` follows if the new chat has another state than the last state of the stream.
        """
        if self._session is None or chat_id == self._chat:
            return
        self._chat = chat_id
        self._command, self._text, self._retrying = None, "", False
        self._pending.append(("chat", {"session": self._session, "chat": chat}))
        if state != self._state:
            self._pending.append(("state", {"session": self._session, "state": state}))
            self._state = state
        self._wake.set()

    def drop(self, command: str) -> None:
        """Give ``notice`` ``command_dropped`` for the command and the state idle, e.g. before a deletion."""
        if self._session is None:
            return
        self._pending.append(("notice", {"session": self._session, "kind": "command_dropped", "command_id": command,
                                         "text": "interrupted: the session is deleted", "language": OWN_LANGUAGE}))
        self._pending.append(("state", {"session": self._session, "state": "idle"}))
        self._state = "idle"
        self._command = None
        self._wake.set()

    def finish(self) -> None:
        """End the stream after the waiting events."""
        self._ended = True
        self._wake.set()

    async def _map(self, item: JsonObject) -> list[Event]:
        kind = item.get("type")
        data = item.get("data") if isinstance(item.get("data"), dict) else {}
        payload = data if isinstance(data, dict) else {}
        if self._session is None or self._chat is None or payload.get("sessionID") != self._chat:
            return []
        sid, chat = self._session, self._chat
        if kind == "session.inbox.delivered":
            inbox = payload.get("inboxID")
            self._command = command_id(inbox) if isinstance(inbox, str) else None
            self._text = ""
            self._retrying = False
            return []
        if kind == "session.retry.scheduled":
            return self._retry(sid, payload)
        if kind in ("session.text.started", "session.reasoning.started", "session.tool.input.started") and self._retrying:
            self._retrying = False          # the model answers again
            return [("status", {"session": sid, "kind": "activity", "text": "thinking", "language": OWN_LANGUAGE})]
        if kind == "session.execution.started":
            return [("state", {"session": sid, "state": "working"})]
        if kind == "session.tool.called":
            self._retrying = False
            return [("status", {"session": sid, "kind": "activity", "text": "using a tool", "language": OWN_LANGUAGE})]
        if kind == "session.step.started":
            # OpenCode starts a step also for each new try: no output yet.
            return [] if self._retrying else [("status", {"session": sid, "kind": "activity", "text": "thinking", "language": OWN_LANGUAGE})]
        if kind == "session.text.ended":
            text = payload.get("text")
            self._text = text if isinstance(text, str) else self._text
            return []
        # The stream can miss inbox.delivered: it opened later. The provider knows the command.
        command = self._command or self._running.get(chat)
        if kind in ("session.execution.succeeded", "session.execution.failed", "session.execution.interrupted"):
            self._running.end(chat, command)
            self._command = None
            self._retrying = False
        if kind == "session.execution.succeeded":
            events: list[Event] = []
            if command is not None:
                text = self._text
                if not text and self._context is not None:
                    text = reply_text(await self._context(chat), command)     # the stream missed text.ended
                events.append(("reply", {"session": sid, "command_id": command, "message": text}))
            else:
                events.extend(await self._background(sid, chat))
            self._text = ""
            return [*events, ("state", {"session": sid, "state": "idle"})]
        if kind in ("session.execution.failed", "session.execution.interrupted"):
            failed = kind == "session.execution.failed"
            error = payload.get("error")
            text = json.dumps(error)[:300] if failed else f"interrupted: {payload.get('reason')}"
            events = []
            if command is not None:
                events.append(("notice", {"session": sid, "kind": "command_failed" if failed else "command_dropped",
                                          "command_id": command, "text": text}))
            return [*events, ("state", {"session": sid, "state": "idle"})]
        return []

    async def _background(self, sid: str, chat: str) -> list[Event]:
        """The result of a turn that no broker command started, e.g. after a background task."""
        text = self._text
        if not text and self._context is not None:
            last, text, _ = last_turn(await self._context(chat))     # the stream missed text.ended
            text = text if last is None else ""
        if not text.strip():
            log.info("%s: a turn without a command ended with no text", self.label)
            return []
        self._background_sent[chat] = time.time() * 1000
        return [("notice", background_result(sid, text))]

    def _retry(self, sid: str, payload: JsonObject) -> list[Event]:
        """``status`` ``retry`` for a scheduled retry: the number of the next try, its time and the error."""
        attempt, at, error = payload.get("attempt"), payload.get("at"), payload.get("error")
        if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 2 or not isinstance(at, (int, float)):
            log.warning("%s: a retry event without attempt or time; it is not passed", self.label)
            return []
        self._retrying = True
        message = error.get("message") if isinstance(error, dict) else None
        return [("status", {"session": sid, "kind": "retry", "text": str(message or "the request failed"),
                            "attempt": attempt, "retry_at": _iso(at)})]

    def _checked(self, name: str, body: JsonObject) -> Event | None:
        try:
            return name, messages.validate_agent_event(name, body)
        except messages.MessageError as exc:
            log.warning("%s: an event is not correct; it is not passed: %s", self.label, exc.summary)
            return None

    async def events(self) -> AsyncIterator[Event]:
        text = codecs.getincrementaldecoder("utf-8")(errors="replace")
        buffer = ""
        read: asyncio.Task[bytes] | None = None
        wake: asyncio.Task[Literal[True]] | None = None
        try:
            while True:
                while self._pending:
                    checked = self._checked(*self._pending.popleft())
                    if checked is not None:
                        yield checked
                if self._ended:
                    return
                reading = read if read is not None else asyncio.ensure_future(self._response.content.readany())
                waking = asyncio.ensure_future(self._wake.wait())
                read, wake = reading, waking
                await asyncio.wait([reading, waking], return_when=asyncio.FIRST_COMPLETED)
                waking.cancel()
                self._wake.clear()
                if not reading.done():
                    continue
                chunk = reading.result()
                read = None
                if not chunk:
                    return
                buffer += text.decode(chunk)
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    if not line.startswith("data:"):
                        continue
                    try:
                        item: JsonValue = json.loads(line[5:].strip())
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(item, dict):
                        continue
                    for name, body in await self._map(item):
                        if name == "state":
                            self._state = str(body.get("state"))
                        checked = self._checked(name, body)
                        if checked is not None:
                            yield checked
        except (aiohttp.ClientError, OSError) as exc:
            raise AgentUnavailableError(f"{self.label}: the stream broke: {exc}") from None
        finally:
            for future in (read, wake):
                if future is not None and not future.done():
                    future.cancel()

    async def close(self) -> None:
        self._response.close()
        if self._on_close is not None:
            self._on_close(self)
