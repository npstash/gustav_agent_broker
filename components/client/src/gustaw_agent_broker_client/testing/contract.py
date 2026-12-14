"""The contract suite of the broker API: a broker runs it against its own code.

Each case sends requests to one agent of the broker and checks the answers against the schema and
the rules of the broker API. ``run_broker_contract`` gives the names of the cases that failed, with
the reason. The agent must run and accept new chats of the users ``user`` and ``other_user`` in the
workspace ``workspace`` with ``force``.
"""
from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import aiohttp

from .. import messages
from ..jsontypes import JsonObject, JsonValue
from ..tls import client_context

type BrokerCase = Callable[["BrokerUnderTest"], Awaitable[None]]

EVENT_WAIT_S = 10.0     # the wait of a case for an event of a session stream


class BrokerContractError(Exception):
    """An answer of the broker does not agree with the broker API."""


@dataclass
class BrokerUnderTest:
    """The broker under test at ``base_url`` with the login, and the agent and the users of the cases."""
    http: aiohttp.ClientSession
    base_url: str
    username: str
    password: str
    agent: str
    workspace: str
    user: str
    other_user: str

    async def call(self, method: str, path: str, body: JsonObject | None = None,
                   password: str | None = None) -> tuple[int, JsonValue]:
        """One request. ``password`` replaces the password of the login."""
        auth = aiohttp.encode_basic_auth(self.username, self.password if password is None else password)
        async with self.http.request(method, self.base_url + path, json=body,
                                     headers={"Authorization": auth}) as answer:
            text = await answer.text()
            value: JsonValue = json.loads(text) if text else None
            return answer.status, value

    async def default_model(self) -> str:
        """The default model of the agent, from GET /agents/{agent}/models."""
        status, body = await self.call("GET", f"/agents/{self.agent}/models")
        expect(status == 200, f"GET /agents/{{agent}}/models gave {status}")
        return str(checked("ModelList", body)["default"])

    async def new_chat(self) -> JsonObject:
        """The fields of a new chat in the workspace of the cases."""
        return {"workspace": self.workspace, "force": True, "model": await self.default_model()}

    async def new_session(self, user: str | None = None) -> JsonObject:
        """A new session of ``user`` (default: the user of the cases) with a new chat."""
        owner = user if user is not None else self.user
        request: JsonObject = {"client": "contract", "user": owner, **await self.new_chat()}
        status, body = await self.call("POST", f"/agents/{self.agent}/sessions", request)
        expect(status == 201, f"POST /agents/{{agent}}/sessions gave {status}, not 201")
        session = checked("Session", body)
        expect(session.get("agent") == self.agent, f"a new session has the agent {session.get('agent')}")
        expect(session.get("client") == "contract", f"a new session has the client {session.get('client')}")
        expect(session.get("user") == owner, f"a new session has the user {session.get('user')}")
        expect(session.get("state") == "idle", f"a new session has the state {session.get('state')}")
        current = session_chat(session)
        expect(current.get("session") == session.get("id"), "the current chat does not name its session")
        expect(current.get("user") == owner and current.get("agent") == self.agent,
               "the current chat does not have the user and the agent of the session")
        expect(current.get("workspace") == self.workspace, f"a new chat has the workspace {current.get('workspace')}")
        return session

    async def new_session_id(self) -> str:
        return str((await self.new_session())["id"])

    async def chats(self, user: str) -> list[JsonObject]:
        """The chats of a user, from GET /agents/{agent}/chats."""
        code, body = await self.call("GET", f"/agents/{self.agent}/chats?user={user}")
        expect(code == 200, f"GET /agents/{{agent}}/chats gave {code}")
        chats = checked("ChatList", body)["chats"]
        if not isinstance(chats, list):
            raise BrokerContractError("the chat list is not a list")
        expect(all(isinstance(chat, dict) and chat.get("user") == user for chat in chats),
               "the chat list of a user has a chat of another user")
        return [chat for chat in chats if isinstance(chat, dict)]

    async def chat(self, user: str, chat_id: str) -> JsonObject | None:
        """The chat ``chat_id`` in the chat list of the user, or None."""
        return next((chat for chat in await self.chats(user) if chat.get("id") == chat_id), None)

    async def select(self, session_id: str, request: JsonObject) -> tuple[int, JsonValue]:
        """POST /agents/{agent}/sessions/{id}/chat."""
        return await self.call("POST", f"/agents/{self.agent}/sessions/{session_id}/chat", request)

    @asynccontextmanager
    async def events(self, session_id: str) -> AsyncIterator[SessionEvents]:
        """The open session stream."""
        auth = aiohttp.encode_basic_auth(self.username, self.password)
        url = f"{self.base_url}/agents/{self.agent}/sessions/{session_id}/events"
        async with self.http.get(url, headers={"Authorization": auth}) as answer:
            expect(answer.status == 200, f"the session stream gave {answer.status}")
            yield SessionEvents(answer)

    async def first_event(self, session_id: str) -> tuple[str, JsonObject]:
        """The first event of the session stream. Check it against the schema."""
        async with self.events(session_id) as stream:
            return await stream.next()


class SessionEvents:
    """The events of one open session stream. Each event is checked against the schema."""

    def __init__(self, answer: aiohttp.ClientResponse):
        self._answer = answer

    async def next(self) -> tuple[str, JsonObject]:
        """The next event. Raise BrokerContractError after EVENT_WAIT_S or at the end of the stream."""
        event, data = "", ""
        try:
            async with asyncio.timeout(EVENT_WAIT_S):
                while True:
                    raw = await self._answer.content.readline()
                    if not raw:
                        raise BrokerContractError("the session stream ended")
                    line = raw.decode("utf-8").rstrip("\r\n")
                    if line.startswith("event:"):
                        event = line[6:].strip()
                    elif line.startswith("data:"):
                        data = line[5:].strip()
                    elif line == "" and event:
                        break
        except TimeoutError:
            raise BrokerContractError(f"the session stream gave no event in {EVENT_WAIT_S} s") from None
        value: JsonValue = json.loads(data)
        try:
            messages.validate_event(event, value)
        except messages.MessageError as exc:
            raise BrokerContractError(f"{event}: {exc}") from None
        if not isinstance(value, dict):
            raise BrokerContractError(f"{event}: not an object")
        return event, value

    async def next_of(self, wanted: str) -> JsonObject:
        """The next event of the type ``wanted``. Skip the other events."""
        while True:
            event, body = await self.next()
            if event == wanted:
                return body


def expect(condition: bool, text: str) -> None:
    if not condition:
        raise BrokerContractError(text)


def checked(name: str, value: JsonValue) -> JsonObject:
    """The value as a message of the schema. Raise BrokerContractError if it does not agree."""
    try:
        messages.validate(name, value)
    except messages.MessageError as exc:
        raise BrokerContractError(f"{name}: {exc}") from None
    if not isinstance(value, dict):
        raise BrokerContractError(f"{name}: not an object")
    return value


def session_chat(body: JsonObject) -> JsonObject:
    """The chat of a checked ``Session`` or ``ChatEvent``."""
    chat = body.get("chat")
    if not isinstance(chat, dict):
        raise BrokerContractError("the message has no chat")
    return chat


def expect_error(code: int, body: JsonValue, status: int, error: str, what: str) -> None:
    expect(code == status, f"{what} gave {code}, not {status}")
    expect(checked("ErrorResponse", body).get("error") == error, f"{what} is not {error}")


async def wrong_login(broker: BrokerUnderTest) -> None:
    code, body = await broker.call("GET", "/agents", password=broker.password + "-wrong")
    expect_error(code, body, 401, "unauthorized", "a wrong login")


async def agent_list(broker: BrokerUnderTest) -> None:
    code, body = await broker.call("GET", "/agents")
    expect(code == 200, f"GET /agents gave {code}")
    agents = checked("AgentList", body)["agents"]
    expect(isinstance(agents, list) and any(isinstance(a, dict) and a.get("name") == broker.agent for a in agents),
           "GET /agents does not list the agent")


async def unknown_agent(broker: BrokerUnderTest) -> None:
    code, body = await broker.call("GET", "/agents/no-such-agent/sessions?client=contract")
    expect_error(code, body, 404, "not_found", "an unknown agent")


async def models_and_efforts(broker: BrokerUnderTest) -> None:
    code, body = await broker.call("GET", f"/agents/{broker.agent}/models")
    expect(code == 200, f"GET /agents/{{agent}}/models gave {code}")
    models = checked("ModelList", body)
    ids = [m.get("id") for m in models["models"] if isinstance(m, dict)] if isinstance(models["models"], list) else []
    expect(models["default"] in ids, "the default model is not in the list of models")
    code, body = await broker.call("GET", f"/agents/{broker.agent}/efforts")
    expect(code == 200, f"GET /agents/{{agent}}/efforts gave {code}")
    efforts = checked("EffortList", body)
    expect(isinstance(efforts["efforts"], list) and efforts["default"] in efforts["efforts"],
           "the default effort is not in the list of efforts")


async def session_ids(broker: BrokerUnderTest, query: str) -> list[str]:
    code, body = await broker.call("GET", f"/agents/{broker.agent}/sessions?{query}")
    expect(code == 200, f"GET /agents/{{agent}}/sessions?{query} gave {code}")
    sessions = checked("SessionList", body)["sessions"]
    return [str(s.get("id")) for s in sessions if isinstance(s, dict)] if isinstance(sessions, list) else []


async def session_create_read_list_delete(broker: BrokerUnderTest) -> None:
    session = await broker.new_session()
    session_id = str(session["id"])
    chat_id = str(session_chat(session)["id"])
    path = f"/agents/{broker.agent}/sessions"
    code, body = await broker.call("GET", f"{path}/{session_id}")
    expect(code == 200, f"GET /agents/{{agent}}/sessions/{{id}} gave {code}")
    read = checked("Session", body)
    expect(read.get("id") == session_id, "GET of the session gives another session")
    expect(session_chat(read).get("id") == chat_id, "GET of the session gives another chat")
    expect(session_id in await session_ids(broker, "client=contract"),
           "the list of the client does not have the new session")
    expect(session_id in await session_ids(broker, f"client=contract&user={broker.user}"),
           "the list of the client and the user does not have the new session")
    expect(session_id not in await session_ids(broker, f"client=contract&user={broker.other_user}"),
           "the list of another user has the new session")
    listed = await broker.chat(broker.user, chat_id)
    expect(listed is not None and listed.get("session") == session_id, "the chat list does not name the session")
    code, _ = await broker.call("DELETE", f"{path}/{session_id}")
    expect(code == 204, f"DELETE gave {code}, not 204")
    code, body = await broker.call("GET", f"{path}/{session_id}")
    expect_error(code, body, 404, "not_found", "a deleted session")
    kept = await broker.chat(broker.user, chat_id)
    expect(kept is not None, "the delete of a session deleted its chat")
    expect(kept is not None and kept.get("session") is None, "the chat of a deleted session names a session")
    code, _ = await broker.call("DELETE", f"/agents/{broker.agent}/chats/{chat_id}")
    expect(code == 204, f"DELETE of a chat gave {code}, not 204")
    expect(await broker.chat(broker.user, chat_id) is None, "a deleted chat is in the chat list")
    code, body = await broker.call("DELETE", f"/agents/{broker.agent}/chats/{chat_id}")
    expect_error(code, body, 404, "not_found", "DELETE of a deleted chat")


async def session_list_needs_the_client(broker: BrokerUnderTest) -> None:
    code, body = await broker.call("GET", f"/agents/{broker.agent}/sessions")
    expect_error(code, body, 400, "bad_request", "a list with no client")


async def user_is_required_and_checked(broker: BrokerUnderTest) -> None:
    chat = await broker.new_chat()
    path = f"/agents/{broker.agent}/sessions"
    for user in ("", "Upper", "a b", "x" * 33, "a/b", "a\n"):
        code, body = await broker.call("POST", path, {"client": "contract", "user": user, **chat})
        expect_error(code, body, 400, "bad_request", f"a session of the user {user!r}")
    code, body = await broker.call("POST", path, {"client": "contract", **chat})
    expect_error(code, body, 400, "bad_request", "a session with no user")
    for query in ("", "?user=", "?user=Upper"):
        code, body = await broker.call("GET", f"/agents/{broker.agent}/chats{query}")
        expect_error(code, body, 400, "bad_request", f"GET /agents/{{agent}}/chats{query}")
    code, body = await broker.call("GET", f"{path}?client=contract&user=Upper")
    expect_error(code, body, 400, "bad_request", "a session list with a user that is not valid")


async def user_root_is_not_a_workspace(broker: BrokerUnderTest) -> None:
    model = await broker.default_model()
    for workspace in (".", "/", "./", "a/b"):
        code, body = await broker.call("POST", f"/agents/{broker.agent}/sessions", {
            "client": "contract", "user": broker.user, "workspace": workspace, "force": True, "model": model})
        expect_error(code, body, 400, "bad_request", f"the workspace {workspace!r}")
    # An existing chat and a new chat in one request.
    code, body = await broker.call("POST", f"/agents/{broker.agent}/sessions", {
        "client": "contract", "user": broker.user, "chat": "x", "workspace": broker.workspace, "model": model})
    expect_error(code, body, 400, "bad_request", "chat with workspace and model")


async def new_chat_gives_a_chat_event(broker: BrokerUnderTest) -> None:
    session = await broker.new_session()
    session_id = str(session["id"])
    first = str(session_chat(session)["id"])
    async with broker.events(session_id) as stream:
        event, _ = await stream.next()
        expect(event == "state", f"the first event is {event}, not state")
        code, body = await broker.select(session_id, await broker.new_chat())
        expect(code == 200, f"POST /agents/{{agent}}/sessions/{{id}}/chat gave {code}")
        changed = checked("Session", body)
        second = session_chat(changed)
        expect(changed.get("id") == session_id, "the session ID changed with the chat")
        expect(second.get("id") != first, "a new chat has the ID of the old chat")
        expect(second.get("session") == session_id, "the new chat does not name the session")
        event_body = await stream.next_of("chat")
        expect(event_body.get("agent") == broker.agent and event_body.get("session") == session_id,
               "the chat event does not have the agent and the session")
        expect(session_chat(event_body).get("id") == second.get("id"), "the chat event does not have the new chat")
        old = await broker.chat(broker.user, first)
        expect(old is not None and old.get("session") is None, "the old chat still names the session")
        code, body = await broker.select(session_id, {"chat": first})
        expect(code == 200, f"the select of the old chat gave {code}")
        expect(session_chat(checked("Session", body)).get("id") == first, "the session does not have the old chat")
        event_body = await stream.next_of("chat")
        expect(session_chat(event_body).get("id") == first, "the chat event does not have the old chat")
    event, _ = await broker.first_event(session_id)
    expect(event == "state", f"the first event of a new stream after a chat change is {event}, not state")


async def chat_in_use(broker: BrokerUnderTest) -> None:
    owner = await broker.new_session()
    taken = str(session_chat(owner)["id"])
    other = await broker.new_session()
    code, body = await broker.select(str(other["id"]), {"chat": taken})
    expect_error(code, body, 409, "chat_in_use", "the select of a chat of another session")
    code, body = await broker.call("POST", f"/agents/{broker.agent}/sessions",
                                   {"client": "contract", "user": broker.user, "chat": taken})
    expect_error(code, body, 409, "chat_in_use", "a new session with a chat of another session")
    code, body = await broker.call("DELETE", f"/agents/{broker.agent}/chats/{taken}")
    expect_error(code, body, 409, "chat_in_use", "DELETE of a current chat")
    code, _ = await broker.call("DELETE", f"/agents/{broker.agent}/sessions/{owner['id']}")
    expect(code == 204, f"DELETE of a session gave {code}, not 204")
    code, body = await broker.select(str(other["id"]), {"chat": taken})
    expect(code == 200, f"the select of a chat with no session gave {code}")
    expect(session_chat(checked("Session", body)).get("id") == taken, "the session does not have the selected chat")


async def chat_of_another_user_is_not_found(broker: BrokerUnderTest) -> None:
    foreign = await broker.new_session(user=broker.other_user)
    foreign_chat = str(session_chat(foreign)["id"])
    code, _ = await broker.call("DELETE", f"/agents/{broker.agent}/sessions/{foreign['id']}")
    expect(code == 204, f"DELETE of a session gave {code}, not 204")
    expect(await broker.chat(broker.user, foreign_chat) is None, "the chat list of a user has a chat of another user")
    session = await broker.new_session()
    for chat_id in (foreign_chat, "no-such-chat"):
        code, body = await broker.select(str(session["id"]), {"chat": chat_id})
        expect_error(code, body, 404, "not_found", f"the select of the chat {chat_id}")
        code, body = await broker.call("POST", f"/agents/{broker.agent}/sessions",
                                       {"client": "contract", "user": broker.user, "chat": chat_id})
        expect_error(code, body, 404, "not_found", f"a new session with the chat {chat_id}")


async def chat_select_is_busy_while_a_command_runs(broker: BrokerUnderTest) -> None:
    session_id = await broker.new_session_id()
    path = f"/agents/{broker.agent}/sessions/{session_id}"
    code, _ = await broker.call("POST", f"{path}/commands", {"id": str(uuid.uuid4()), "text": "contract", "mode": "text"})
    expect(code == 202, f"a command gave {code}, not 202")
    code, body = await broker.select(session_id, await broker.new_chat())
    expect_error(code, body, 409, "busy", "a chat change while a command runs")
    await broker.call("POST", f"{path}/interrupt")


async def settings_change_the_current_chat(broker: BrokerUnderTest) -> None:
    code, body = await broker.call("GET", f"/agents/{broker.agent}/efforts")
    expect(code == 200, f"GET /agents/{{agent}}/efforts gave {code}")
    effort = checked("EffortList", body)["default"]
    session = await broker.new_session()
    code, body = await broker.call("PUT", f"/agents/{broker.agent}/sessions/{session['id']}/settings",
                                   {"effort": effort, "instructions": "Answer short."})
    expect(code == 200, f"PUT /agents/{{agent}}/sessions/{{id}}/settings gave {code}")
    changed = session_chat(checked("Session", body))
    expect(changed.get("effort") == effort and changed.get("id") == session_chat(session).get("id"),
           "the settings did not change the current chat")


async def stream_starts_with_state(broker: BrokerUnderTest) -> None:
    session_id = await broker.new_session_id()
    event, body = await broker.first_event(session_id)
    expect(event == "state", f"the first event is {event}, not state")
    expect(body.get("agent") == broker.agent, "the first event does not have the name of the agent")
    expect(body.get("session") == session_id, "the first event does not have the session")


async def command_and_interrupt(broker: BrokerUnderTest) -> None:
    session_id = await broker.new_session_id()
    path = f"/agents/{broker.agent}/sessions/{session_id}"
    command: JsonObject = {"id": str(uuid.uuid4()), "text": "contract", "mode": "text"}
    code, body = await broker.call("POST", f"{path}/commands", command)
    expect(code == 202, f"a command gave {code}, not 202")
    accepted = checked("CommandAccepted", body)
    expect(accepted.get("status") == "accepted" and accepted.get("id") == command["id"],
           "a new command is not accepted with its ID")
    code, body = await broker.call("POST", f"{path}/interrupt")
    expect(code == 200, f"an interrupt gave {code}")
    expect(checked("SessionResult", body).get("session_state") == "idle", "an interrupt does not give the state idle")


BROKER_CASES: dict[str, BrokerCase] = {
    "wrong_login": wrong_login,
    "agent_list": agent_list,
    "unknown_agent": unknown_agent,
    "models_and_efforts": models_and_efforts,
    "session_create_read_list_delete": session_create_read_list_delete,
    "session_list_needs_the_client": session_list_needs_the_client,
    "stream_starts_with_state": stream_starts_with_state,
    "command_and_interrupt": command_and_interrupt,
    "user_is_required_and_checked": user_is_required_and_checked,
    "user_root_is_not_a_workspace": user_root_is_not_a_workspace,
    "new_chat_gives_a_chat_event": new_chat_gives_a_chat_event,
    "chat_in_use": chat_in_use,
    "chat_of_another_user_is_not_found": chat_of_another_user_is_not_found,
    "chat_select_is_busy_while_a_command_runs": chat_select_is_busy_while_a_command_runs,
    "settings_change_the_current_chat": settings_change_the_current_chat,
}


async def run_broker_contract(base_url: str, *, username: str, password: str, cert_file: Path, agent: str,
                              workspace: str = "contract", user: str = "contract",
                              other_user: str = "contract-other") -> dict[str, str]:
    """Run each case against the broker at ``base_url``. Give the failed cases: name -> reason."""
    failed: dict[str, str] = {}
    connector = aiohttp.TCPConnector(ssl=client_context(cert_file))
    async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=30)) as http:
        broker = BrokerUnderTest(http=http, base_url=base_url.rstrip("/"), username=username, password=password,
                                 agent=agent, workspace=workspace, user=user, other_user=other_user)
        for name, case in BROKER_CASES.items():
            try:
                await case(broker)
            except BrokerContractError as exc:
                failed[name] = str(exc)
    return failed
