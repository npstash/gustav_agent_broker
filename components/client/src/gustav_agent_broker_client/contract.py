"""The contract suite of the agent API: an agent runs it against its own code.

Each case sends requests to one agent and checks the answers against the schema and the rules
of the agent API. ``run_contract`` gives the names of the cases that failed, with the reason.
The agent must accept new chats of the users ``user_id`` and ``other_user_id`` in the workspace
``workspace`` with ``force``.
"""
from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

import aiohttp

from . import messages
from .jsontypes import JsonObject, JsonValue

Case = Callable[["Agent"], Awaitable[None]]

EVENT_WAIT_S = 10.0     # CONTRACT_EVENT_WAIT: the wait of a case for an event or for the state idle


class ContractError(Exception):
    """An answer of the agent does not agree with the agent API."""


class Agent:
    """The agent under test at ``base_url``, e.g. ``http://127.0.0.1:38444``, and the users of the cases."""

    def __init__(self, http: aiohttp.ClientSession, base_url: str, workspace: str, user_id: str = "contract",
                 other_user_id: str = "contract-other"):
        self.http = http
        self.base_url = base_url.rstrip("/")
        self.workspace = workspace
        self.user_id = user_id
        self.other_user_id = other_user_id

    async def call(self, method: str, path: str, body: JsonObject | None = None) -> tuple[int, JsonValue]:
        async with self.http.request(method, self.base_url + path, json=body) as answer:
            text = await answer.text()
            value: JsonValue = json.loads(text) if text else None
            return answer.status, value

    async def default_model(self) -> str:
        """The DEFAULT_MODEL of the agent, from GET /models."""
        status, body = await self.call("GET", "/models")
        expect(status == 200, f"GET /models gave {status}")
        return str(checked("ModelList", body)["default"])

    async def new_chat(self) -> JsonObject:
        """The fields of a new chat in the workspace of the cases."""
        return {"workspace": self.workspace, "force": True, "model": await self.default_model()}

    async def new_session(self, extra: JsonObject | None = None, user_id: str | None = None) -> JsonObject:
        """A new session of ``user_id`` (default: the user of the cases) with a new chat."""
        owner = user_id if user_id is not None else self.user_id
        request: JsonObject = {"client": "contract", "user_id": owner, **await self.new_chat()}
        status, body = await self.call("POST", "/sessions", {**request, **(extra or {})})
        expect(status == 201, f"POST /sessions gave {status}, not 201")
        session = checked("Session", body)
        expect(session.get("state") == "idle", f"a new session has the state {session.get('state')}")
        expect(session.get("user_id") == owner, f"a new session has the user {session.get('user')}")
        current = session_chat(session)
        expect(current.get("session") == session.get("id"), "the current chat does not name its session")
        expect(current.get("user_id") == owner, "the current chat does not have the user of the session")
        expect(current.get("workspace") == self.workspace, f"a new chat has the workspace {current.get('workspace')}")
        return session

    async def new_session_id(self) -> str:
        return str((await self.new_session())["id"])

    async def chats(self, user_id: str) -> list[JsonObject]:
        """The chats of a user, from GET /chats."""
        code, body = await self.call("GET", f"/chats?user_id={user_id}")
        expect(code == 200, f"GET /chats gave {code}")
        chats = checked("ChatList", body)["chats"]
        if not isinstance(chats, list):
            raise ContractError("the chat list is not a list")
        expect(all(isinstance(chat, dict) and chat.get("user_id") == user_id for chat in chats),
               "the chat list of a user has a chat of another user")
        return [chat for chat in chats if isinstance(chat, dict)]

    async def chat(self, user_id: str, chat_id: str) -> JsonObject | None:
        """The chat ``chat_id`` in the chat list of the user, or None."""
        return next((chat for chat in await self.chats(user_id) if chat.get("id") == chat_id), None)

    async def select(self, session_id: str, request: JsonObject) -> tuple[int, JsonValue]:
        """POST /sessions/{id}/chat."""
        return await self.call("POST", f"/sessions/{session_id}/chat", request)

    @asynccontextmanager
    async def events(self, session_id: str) -> AsyncIterator[SessionEvents]:
        """The open session stream."""
        async with self.http.get(f"{self.base_url}/sessions/{session_id}/events") as answer:
            expect(answer.status == 200, f"the session stream gave {answer.status}")
            yield SessionEvents(answer)

    async def first_event(self, session_id: str) -> tuple[str, JsonObject]:
        async with self.events(session_id) as stream:
            return await stream.next()

    async def stop_command(self, session_id: str) -> None:
        """Interrupt the command of the session and wait up to CONTRACT_EVENT_WAIT for the state idle."""
        await self.call("POST", f"/sessions/{session_id}/interrupt")
        end = asyncio.get_running_loop().time() + EVENT_WAIT_S
        while True:
            code, body = await self.call("GET", f"/sessions/{session_id}")
            if code == 200 and isinstance(body, dict) and body.get("state") == "idle":
                return
            expect(asyncio.get_running_loop().time() < end, "the session is not idle after an interrupt")
            await asyncio.sleep(0.2)


class SessionEvents:
    """The events of one open session stream. Each event is checked against the agent API."""

    def __init__(self, answer: aiohttp.ClientResponse):
        self._answer = answer

    async def next(self) -> tuple[str, JsonObject]:
        """The next event. Raise ContractError after EVENT_WAIT_S or at the end of the stream."""
        event, data = "", ""
        try:
            async with asyncio.timeout(EVENT_WAIT_S):
                while True:
                    raw = await self._answer.content.readline()
                    if not raw:
                        raise ContractError("the session stream ended")
                    line = raw.decode("utf-8").rstrip("\r\n")
                    if line.startswith("event:"):
                        event = line[6:].strip()
                    elif line.startswith("data:"):
                        data = line[5:].strip()
                    elif line == "" and event:
                        break
        except TimeoutError:
            raise ContractError(f"the session stream gave no event in {EVENT_WAIT_S} s") from None
        body = checked(messages.AGENT_EVENT_SCHEMAS.get(event, event), json.loads(data))
        expect("agent" not in body, "an event of the agent API has the field agent")
        return event, body

    async def next_of(self, wanted: str) -> JsonObject:
        """The next event of the type ``wanted``. Skip the other events."""
        while True:
            event, body = await self.next()
            if event == wanted:
                return body


def expect(condition: bool, text: str) -> None:
    if not condition:
        raise ContractError(text)


def checked(name: str, value: JsonValue) -> JsonObject:
    """The value as a message of the schema. Raise ContractError if it does not agree."""
    try:
        messages.validate(name, value)
    except messages.MessageError as exc:
        raise ContractError(f"{name}: {exc}") from None
    except KeyError:
        raise ContractError(f"{name}: not a message of the schema") from None
    if not isinstance(value, dict):
        raise ContractError(f"{name}: not an object")
    return value


def session_chat(body: JsonObject) -> JsonObject:
    """The chat of a checked ``Session`` or chat event."""
    chat = body.get("chat")
    if not isinstance(chat, dict):
        raise ContractError("the message has no chat")
    return chat


def expect_error(code: int, body: JsonValue, status: int, error: str, what: str) -> None:
    expect(code == status, f"{what} gave {code}, not {status}")
    expect(checked("ErrorResponse", body).get("error") == error, f"{what} is not {error}")


async def status(agent: Agent) -> None:
    code, body = await agent.call("GET", "/status")
    expect(code == 200, f"GET /status gave {code}")
    checked("AgentStatus", body)


async def session_create_list_read(agent: Agent) -> None:
    session_id = await agent.new_session_id()
    code, body = await agent.call("GET", "/sessions")
    expect(code == 200, f"GET /sessions gave {code}")
    listed = checked("SessionList", body)
    sessions = listed.get("sessions")
    expect(isinstance(sessions, list) and any(isinstance(s, dict) and s.get("id") == session_id for s in sessions),
           "GET /sessions does not list the new session")
    code, body = await agent.call("GET", f"/sessions/{session_id}")
    expect(code == 200, f"GET /sessions/{{id}} gave {code}")
    checked("Session", body)


async def nested_workspace(agent: Agent) -> None:
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id, "workspace": "a/b",
                                                        "force": True, "model": await agent.default_model()})
    expect_error(code, body, 400, "bad_request", "a nested workspace")


async def user_root_is_not_a_workspace(agent: Agent) -> None:
    model = await agent.default_model()
    for workspace in (".", "/", "./"):
        code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id,
                                                            "workspace": workspace, "force": True, "model": model})
        expect_error(code, body, 400, "bad_request", f"the workspace {workspace!r}")


async def user_is_required_and_checked(agent: Agent) -> None:
    chat = await agent.new_chat()
    for user_id in ("", "Upper", "a b", "x" * 33, "a/b", "a\n", ".."):
        code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": user_id, **chat})
        expect_error(code, body, 400, "bad_request", f"a session of the user {user_id!r}")
    code, body = await agent.call("POST", "/sessions", {"client": "contract", **chat})
    expect_error(code, body, 400, "bad_request", "a session with no user")
    for query in ("", "?user_id=", "?user_id=Upper"):
        code, body = await agent.call("GET", f"/chats{query}")
        expect_error(code, body, 400, "bad_request", f"GET /chats{query}")


async def stream_starts_with_state(agent: Agent) -> None:
    session_id = await agent.new_session_id()
    event, _ = await agent.first_event(session_id)
    expect(event == "state", f"the first event is {event}, not state")


async def interrupt_with_no_command(agent: Agent) -> None:
    session_id = await agent.new_session_id()
    code, body = await agent.call("POST", f"/sessions/{session_id}/interrupt")
    expect(code == 200, f"an interrupt with no command gave {code}")
    result = checked("SessionResult", body)
    expect(result.get("session_state") == "idle", f"an interrupt with no command gave the state {result.get('session_state')}")


async def duplicate_command(agent: Agent) -> None:
    session_id = await agent.new_session_id()
    command: JsonObject = {"id": str(uuid.uuid4()), "text": "contract", "mode": "text"}
    code, body = await agent.call("POST", f"/sessions/{session_id}/commands", command)
    expect(code == 202, f"a command gave {code}, not 202")
    expect(checked("CommandAccepted", body).get("status") == "accepted", "a new command is not accepted")
    code, body = await agent.call("POST", f"/sessions/{session_id}/commands", command)
    expect(code == 202, f"the same command again gave {code}, not 202")
    expect(checked("CommandAccepted", body).get("status") == "duplicate", "the same command again is not a duplicate")
    await agent.stop_command(session_id)


async def delete_session_keeps_the_chat(agent: Agent) -> None:
    session = await agent.new_session()
    session_id = str(session["id"])
    chat_id = str(session_chat(session)["id"])
    listed = await agent.chat(agent.user_id, chat_id)
    expect(listed is not None and listed.get("session") == session_id, "GET /chats does not name the session")
    code, _ = await agent.call("DELETE", f"/sessions/{session_id}")
    expect(code == 204, f"DELETE gave {code}, not 204")
    code, body = await agent.call("GET", f"/sessions/{session_id}")
    expect_error(code, body, 404, "not_found", "a deleted session")
    kept = await agent.chat(agent.user_id, chat_id)
    expect(kept is not None, "the delete of a session deleted its chat")
    expect(kept is not None and kept.get("session") is None, "the chat of a deleted session names a session")
    code, _ = await agent.call("DELETE", f"/chats/{chat_id}")
    expect(code == 204, f"DELETE /chats/{{chat}} gave {code}, not 204")
    expect(await agent.chat(agent.user_id, chat_id) is None, "a deleted chat is in GET /chats")
    code, body = await agent.call("DELETE", f"/chats/{chat_id}")
    expect_error(code, body, 404, "not_found", "DELETE of a deleted chat")


async def new_chat_gives_a_chat_event(agent: Agent) -> None:
    session = await agent.new_session()
    session_id = str(session["id"])
    first = str(session_chat(session)["id"])
    async with agent.events(session_id) as stream:
        event, _ = await stream.next()
        expect(event == "state", f"the first event is {event}, not state")
        code, body = await agent.select(session_id, await agent.new_chat())
        expect(code == 200, f"POST /sessions/{{id}}/chat gave {code}")
        changed = checked("Session", body)
        second = session_chat(changed)
        expect(changed.get("id") == session_id, "the session ID changed with the chat")
        expect(second.get("id") != first, "a new chat has the ID of the old chat")
        expect(second.get("session") == session_id, "the new chat does not name the session")
        event_body = await stream.next_of("chat")
        expect(event_body.get("session") == session_id, "the chat event does not have the session")
        expect(session_chat(event_body).get("id") == second.get("id"), "the chat event does not have the new chat")
        old = await agent.chat(agent.user_id, first)
        expect(old is not None and old.get("session") is None, "the old chat still names the session")
        code, body = await agent.select(session_id, {"chat": first})
        expect(code == 200, f"the select of the old chat gave {code}")
        expect(session_chat(checked("Session", body)).get("id") == first, "the session does not have the old chat")
        event_body = await stream.next_of("chat")
        expect(session_chat(event_body).get("id") == first, "the chat event does not have the old chat")
    event, _ = await agent.first_event(session_id)
    expect(event == "state", f"the first event of a new stream after a chat change is {event}, not state")


async def clear_gives_a_new_chat(agent: Agent) -> None:
    session = await agent.new_session()
    session_id = str(session["id"])
    first = str(session_chat(session)["id"])
    async with agent.events(session_id) as stream:
        await stream.next()
        code, _ = await agent.call("POST", f"/sessions/{session_id}/commands",
                                   {"id": str(uuid.uuid4()), "text": "/clear", "mode": "text"})
        expect(code == 202, f"the command /clear gave {code}, not 202")
        event_body = await stream.next_of("chat")
        new = session_chat(event_body)
        expect(new.get("id") != first, "/clear did not give a new chat")
        expect(new.get("workspace") == session_chat(session).get("workspace"), "the chat of /clear has another workspace")
        expect(new.get("session") == session_id, "the chat of /clear does not name the session")
        await stream.next_of("state")
    code, body = await agent.call("GET", f"/sessions/{session_id}")
    expect(code == 200 and session_chat(checked("Session", body)).get("id") == new.get("id"),
           "the session does not have the chat of /clear")
    old = await agent.chat(agent.user_id, first)
    expect(old is not None and old.get("session") is None, "the chat before /clear still names the session")


async def chat_in_use(agent: Agent) -> None:
    owner = await agent.new_session()
    taken = str(session_chat(owner)["id"])
    other = await agent.new_session()
    code, body = await agent.select(str(other["id"]), {"chat": taken})
    expect_error(code, body, 409, "chat_in_use", "the select of a chat of another session")
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id, "chat": taken})
    expect_error(code, body, 409, "chat_in_use", "a new session with a chat of another session")
    code, body = await agent.call("DELETE", f"/chats/{taken}")
    expect_error(code, body, 409, "chat_in_use", "DELETE of a current chat")
    code, _ = await agent.call("DELETE", f"/sessions/{owner['id']}")
    expect(code == 204, f"DELETE of a session gave {code}, not 204")
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id, "chat": taken})
    expect(code == 201, f"a new session with a chat that no session has gave {code}, not 201")
    expect(session_chat(checked("Session", body)).get("id") == taken, "the new session does not have the chat")


async def chat_of_another_user_is_not_found(agent: Agent) -> None:
    foreign = await agent.new_session(user_id=agent.other_user_id)
    foreign_chat = str(session_chat(foreign)["id"])
    code, _ = await agent.call("DELETE", f"/sessions/{foreign['id']}")
    expect(code == 204, f"DELETE of a session gave {code}, not 204")
    expect(await agent.chat(agent.user_id, foreign_chat) is None, "the chat list of a user has a chat of another user")
    session = await agent.new_session()
    for chat_id in (foreign_chat, "no-such-chat"):
        code, body = await agent.select(str(session["id"]), {"chat": chat_id})
        expect_error(code, body, 404, "not_found", f"the select of the chat {chat_id}")
        code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id, "chat": chat_id})
        expect_error(code, body, 404, "not_found", f"a new session with the chat {chat_id}")


async def chat_select_is_busy_while_a_command_runs(agent: Agent) -> None:
    session_id = await agent.new_session_id()
    code, _ = await agent.call("POST", f"/sessions/{session_id}/commands",
                               {"id": str(uuid.uuid4()), "text": "contract", "mode": "text"})
    expect(code == 202, f"a command gave {code}, not 202")
    code, body = await agent.select(session_id, await agent.new_chat())
    expect_error(code, body, 409, "busy", "a chat change while a command runs")
    code, body = await agent.call("PUT", f"/sessions/{session_id}/settings", {"instructions": "Answer short."})
    expect_error(code, body, 409, "busy", "a change of the settings while a command runs")
    await agent.stop_command(session_id)


async def workspace_traversal_is_refused(agent: Agent) -> None:
    model = await agent.default_model()
    for workspace in ("..", f"../{agent.other_user_id}/{agent.workspace}", f"{agent.workspace}/..", "a/../b",
                      f"{agent.workspace}/", f"{agent.workspace}\n"):
        code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id,
                                                            "workspace": workspace, "force": True, "model": model})
        expect_error(code, body, 400, "bad_request", f"the workspace {workspace!r}")
    session = await agent.new_session()
    path = str(session_chat(session).get("workspace_path"))
    expect(path.endswith(f"/{agent.user_id}/{agent.workspace}"),
           f"the folder {path} of a chat does not end with <user>/<workspace>")


async def chat_of_another_user_in_use_is_not_found(agent: Agent) -> None:
    foreign = await agent.new_session(user_id=agent.other_user_id)      # its session keeps the chat
    foreign_chat = str(session_chat(foreign)["id"])
    session_id = await agent.new_session_id()
    code, missing = await agent.select(session_id, {"chat": "no-such-chat"})
    expect_error(code, missing, 404, "not_found", "the select of a missing chat")
    code, body = await agent.select(session_id, {"chat": foreign_chat})
    expect_error(code, body, 404, "not_found", "the select of a current chat of another user")
    expect(body == missing, "a chat of another user and a missing chat give different answers")
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id, "chat": foreign_chat})
    expect_error(code, body, 404, "not_found", "a new session with a current chat of another user")


async def missing_folder_needs_force(agent: Agent) -> None:
    folder = f"contract-missing-{uuid.uuid4().hex[:12]}"
    model = await agent.default_model()
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id, "workspace": folder,
                                                        "force": False, "model": model})
    expect_error(code, body, 404, "workspace_not_found", "a new chat in a missing folder without force")
    session_id = await agent.new_session_id()
    code, body = await agent.select(session_id, {"workspace": folder, "model": model})
    expect_error(code, body, 404, "workspace_not_found", "a change to a new chat in a missing folder without force")


async def create_needs_one_chat_choice(agent: Agent) -> None:
    model = await agent.default_model()
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id})
    expect_error(code, body, 400, "bad_request", "a new session with no chat")
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id, "chat": "x",
                                                        "workspace": agent.workspace, "model": model})
    expect_error(code, body, 400, "bad_request", "a new session with an existing chat and a new chat")


async def select_of_an_unknown_session_is_not_found(agent: Agent) -> None:
    code, body = await agent.select("no-such-session", await agent.new_chat())
    expect_error(code, body, 404, "not_found", "the select for a missing session")


async def select_of_the_current_chat_changes_nothing(agent: Agent) -> None:
    session = await agent.new_session()
    session_id = str(session["id"])
    current = str(session_chat(session)["id"])
    async with agent.events(session_id) as stream:
        await stream.next_of("state")
        code, body = await agent.select(session_id, {"chat": current})
        expect(code == 200, f"the select of the current chat gave {code}")
        expect(session_chat(checked("Session", body)).get("id") == current, "the select of the current chat changed it")
        code, body = await agent.select(session_id, await agent.new_chat())
        expect(code == 200, f"POST /sessions/{{id}}/chat gave {code}")
        second = session_chat(checked("Session", body)).get("id")
        event_body = await stream.next_of("chat")
        expect(session_chat(event_body).get("id") == second,
               "the select of the current chat gave an event chat")


async def settings_change_the_model_of_the_current_chat(agent: Agent) -> None:
    code, body = await agent.call("GET", "/models")
    models = checked("ModelList", body)
    ids = [str(m.get("id")) for m in models["models"] if isinstance(m, dict)] if isinstance(models["models"], list) else []
    other = next((m for m in ids if m != models["default"]), str(models["default"]))
    session = await agent.new_session()
    code, body = await agent.call("PUT", f"/sessions/{session['id']}/settings", {"model": other})
    expect(code == 200, f"a change of the model gave {code}")
    changed = session_chat(checked("Session", body))
    expect(changed.get("model") == other and changed.get("id") == session_chat(session).get("id"),
           "the change of the model did not change the current chat")


async def duplicate_after_a_chat_change(agent: Agent) -> None:
    session_id = await agent.new_session_id()
    command: JsonObject = {"id": str(uuid.uuid4()), "text": "contract", "mode": "text"}
    code, _ = await agent.call("POST", f"/sessions/{session_id}/commands", command)
    expect(code == 202, f"a command gave {code}, not 202")
    await agent.stop_command(session_id)
    code, _ = await agent.select(session_id, await agent.new_chat())
    expect(code == 200, f"a change of the chat gave {code}")
    code, body = await agent.call("POST", f"/sessions/{session_id}/commands", command)
    expect(code == 202, f"the same command after a change of the chat gave {code}, not 202")
    expect(checked("CommandAccepted", body).get("status") == "duplicate",
           "the same command after a change of the chat is not a duplicate")


async def chat_keeps_its_workspace(agent: Agent) -> None:
    session = await agent.new_session()
    session_id = str(session["id"])
    first = session_chat(session)
    code, _ = await agent.select(session_id, {**await agent.new_chat(), "workspace": f"{agent.workspace}-second"})
    expect(code == 200, f"a change to a chat in another workspace gave {code}")
    code, body = await agent.select(session_id, {"chat": str(first["id"])})
    expect(code == 200, f"the select of the first chat gave {code}")
    back = session_chat(checked("Session", body))
    expect((back.get("workspace"), back.get("workspace_path")) == (first.get("workspace"), first.get("workspace_path")),
           "the first chat has another workspace after the changes")


async def models_and_efforts(agent: Agent) -> None:
    code, body = await agent.call("GET", "/models")
    expect(code == 200, f"GET /models gave {code}")
    models = checked("ModelList", body)
    ids = [m.get("id") for m in models["models"] if isinstance(m, dict)] if isinstance(models["models"], list) else []
    expect(models["default"] in ids, "the default model is not in the list of models")
    code, body = await agent.call("GET", "/efforts")
    expect(code == 200, f"GET /efforts gave {code}")
    efforts = checked("EffortList", body)
    expect(isinstance(efforts["efforts"], list) and efforts["default"] in efforts["efforts"],
           "the default effort is not in the list of efforts")


async def session_settings(agent: Agent) -> None:
    code, body = await agent.call("GET", "/efforts")
    efforts = checked("EffortList", body)
    session = await agent.new_session()
    chat = session_chat(session)
    expect(chat.get("model") == await agent.default_model(), "the chat does not have the requested model")
    expect(chat.get("effort") == efforts["default"], "a chat with no effort does not have the default effort")
    expect(session.get("tools") == {"allow": None, "deny": []}, "a session with no tools does not have each tool")
    code, body = await agent.call("PUT", f"/sessions/{session['id']}/settings", {"effort": efforts["default"]})
    expect(code == 200, f"PUT /sessions/{{id}}/settings gave {code}")
    changed = session_chat(checked("Session", body))
    expect(changed.get("id") == chat.get("id") and changed.get("effort") == efforts["default"],
           "the settings did not change the current chat")
    code, body = await agent.call("PUT", f"/sessions/{session['id']}/settings", {"instructions": "Answer short."})
    expect(code == 200, f"instructions in PUT /sessions/{{id}}/settings gave {code}")
    checked("Session", body)
    code, body = await agent.call("PUT", f"/sessions/{session['id']}/settings", {"effort": "no-such-effort"})
    expect_error(code, body, 400, "invalid_setting", "an unknown effort")


async def model_is_required(agent: Agent) -> None:
    code, body = await agent.call("POST", "/sessions", {"client": "contract", "user_id": agent.user_id,
                                                        "workspace": agent.workspace, "force": True})
    expect_error(code, body, 400, "bad_request", "a session with no model")


async def delete_of_a_working_session(agent: Agent) -> None:
    session = await agent.new_session()
    session_id = str(session["id"])
    chat_id = str(session_chat(session)["id"])
    code, _ = await agent.call("POST", f"/sessions/{session_id}/commands",
                           {"id": str(uuid.uuid4()), "text": "contract", "mode": "text"})
    expect(code == 202, f"a command gave {code}, not 202")
    code, _ = await agent.call("DELETE", f"/sessions/{session_id}")
    expect(code == 204, f"DELETE of a working session gave {code}, not 204")
    listed = await agent.chat(agent.user_id, chat_id)
    expect(listed is not None and listed.get("session") is None, "the chat of a deleted working session names a session")
    code, body = await agent.call("POST", f"/sessions", {"client": "contract", "user_id": agent.user_id, "chat": chat_id})
    expect(code == 201, f"a new session with the chat of a deleted working session gave {code}, not 201")
    expect(checked("Session", body).get("state") == "idle", "the chat of a deleted working session still runs a command")


async def workspaces(agent: Agent, user_id: str) -> list[str]:
    """The workspaces of a user, from GET /workspaces."""
    code, body = await agent.call("GET", f"/workspaces?user_id={user_id}")
    expect(code == 200, f"GET /workspaces gave {code}")
    names = checked("WorkspaceList", body)["workspaces"]
    return [str(name) for name in names] if isinstance(names, list) else []


async def workspace_list(agent: Agent) -> None:
    user_id = uuid.uuid4().hex
    expect(await workspaces(agent, user_id) == [], "a user with no data has workspaces")
    session = await agent.new_session(user_id=user_id)
    expect(await workspaces(agent, user_id) == [agent.workspace], "GET /workspaces does not give the workspace of a chat")
    code, _ = await agent.call("DELETE", f"/sessions/{session['id']}")
    expect(code == 204, f"DELETE of a session gave {code}, not 204")
    code, _ = await agent.call("DELETE", f"/chats/{session_chat(session)['id']}")
    expect(code == 204, f"DELETE of a chat gave {code}, not 204")
    expect(await workspaces(agent, user_id) == [agent.workspace], "GET /workspaces does not give a workspace with no chat")
    for query in ("", "?user_id=", "?user_id=Upper"):
        code, body = await agent.call("GET", f"/workspaces{query}")
        expect_error(code, body, 400, "bad_request", f"GET /workspaces{query}")
    code, _ = await agent.call("DELETE", f"/users/{user_id}")
    expect(code == 204, f"DELETE of a user gave {code}, not 204")


async def delete_user(agent: Agent) -> None:
    user_id = uuid.uuid4().hex
    kept = await agent.new_session()
    working = await agent.new_session(user_id=user_id)
    free = await agent.new_session(user_id=user_id)
    code, _ = await agent.call("DELETE", f"/sessions/{free['id']}")
    expect(code == 204, f"DELETE of a session gave {code}, not 204")
    code, _ = await agent.call("POST", f"/sessions/{working['id']}/commands",
                               {"id": str(uuid.uuid4()), "text": "contract", "mode": "text"})
    expect(code == 202, f"a command gave {code}, not 202")
    code, _ = await agent.call("DELETE", f"/users/{user_id}")
    expect(code == 204, f"DELETE of a user gave {code}, not 204")
    code, body = await agent.call("GET", f"/sessions/{working['id']}")
    expect_error(code, body, 404, "not_found", "a session of a deleted user")
    expect(await agent.chats(user_id) == [], "a deleted user has chats")
    expect(await workspaces(agent, user_id) == [], "a deleted user has workspaces")
    code, _ = await agent.call("DELETE", f"/users/{user_id}")
    expect(code == 204, f"DELETE of a user with no data gave {code}, not 204")
    code, _ = await agent.call("GET", f"/sessions/{kept['id']}")
    expect(code == 200, "the delete of a user deleted a session of another user")
    expect(agent.workspace in await workspaces(agent, agent.user_id),
           "the delete of a user deleted a workspace of another user")
    for wrong in ("Upper", "a%20b"):
        code, body = await agent.call("DELETE", f"/users/{wrong}")
        expect_error(code, body, 400, "bad_request", f"DELETE of the user {wrong!r}")


CASES: dict[str, Case] = {
    "models_and_efforts": models_and_efforts,
    "session_settings": session_settings,
    "model_is_required": model_is_required,
    "status": status,
    "session_create_list_read": session_create_list_read,
    "nested_workspace": nested_workspace,
    "user_root_is_not_a_workspace": user_root_is_not_a_workspace,
    "user_is_required_and_checked": user_is_required_and_checked,
    "stream_starts_with_state": stream_starts_with_state,
    "interrupt_with_no_command": interrupt_with_no_command,
    "duplicate_command": duplicate_command,
    "delete_session_keeps_the_chat": delete_session_keeps_the_chat,
    "new_chat_gives_a_chat_event": new_chat_gives_a_chat_event,
    "clear_gives_a_new_chat": clear_gives_a_new_chat,
    "chat_in_use": chat_in_use,
    "chat_of_another_user_is_not_found": chat_of_another_user_is_not_found,
    "chat_select_is_busy_while_a_command_runs": chat_select_is_busy_while_a_command_runs,
    "workspace_traversal_is_refused": workspace_traversal_is_refused,
    "chat_of_another_user_in_use_is_not_found": chat_of_another_user_in_use_is_not_found,
    "missing_folder_needs_force": missing_folder_needs_force,
    "create_needs_one_chat_choice": create_needs_one_chat_choice,
    "select_of_an_unknown_session_is_not_found": select_of_an_unknown_session_is_not_found,
    "select_of_the_current_chat_changes_nothing": select_of_the_current_chat_changes_nothing,
    "settings_change_the_model_of_the_current_chat": settings_change_the_model_of_the_current_chat,
    "duplicate_after_a_chat_change": duplicate_after_a_chat_change,
    "chat_keeps_its_workspace": chat_keeps_its_workspace,
    "delete_of_a_working_session": delete_of_a_working_session,
    "workspace_list": workspace_list,
    "delete_user": delete_user,
}


async def run_contract(base_url: str, workspace: str = "contract", user_id: str = "contract",
                       other_user_id: str = "contract-other") -> dict[str, str]:
    """Run each case against the agent at ``base_url``. Give the failed cases: name -> reason."""
    failed: dict[str, str] = {}
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as http:
        agent = Agent(http=http, base_url=base_url, workspace=workspace, user_id=user_id, other_user_id=other_user_id)
        for name, case in CASES.items():
            try:
                await case(agent)
            except ContractError as exc:
                failed[name] = str(exc)
    return failed
