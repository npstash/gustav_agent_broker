"""Typed objects for the messages of the broker API.

Each ``parse_*`` function checks a JSON body against the schema first. Then it makes the
typed object. A body that does not agree with the schema raises MessageError.
"""
from __future__ import annotations

import datetime
import enum
import json
from dataclasses import dataclass

from . import messages
from .jsontypes import JsonObject, JsonValue
from .messages import MessageError


class SessionState(enum.StrEnum):
    IDLE = "idle"
    WORKING = "working"
    STOPPED = "stopped"


class ContainerState(enum.StrEnum):
    """The Docker state of the container of an agent. MISSING: no container exists."""
    RUNNING = "running"
    EXITED = "exited"
    RESTARTING = "restarting"
    PAUSED = "paused"
    CREATED = "created"
    DEAD = "dead"
    MISSING = "missing"


class AgentState(enum.StrEnum):
    OK = "ok"
    UNREACHABLE = "unreachable"


class Provider(enum.StrEnum):
    AGENT_API = "agent_api"
    OPENCODE = "opencode"


class CommandMode(enum.StrEnum):
    VOICE = "voice"
    TEXT = "text"


class CommandStatus(enum.StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"


class Applied(enum.StrEnum):
    NOW = "now"
    AT_RESTART = "at_restart"


class ErrorCode(enum.StrEnum):
    BAD_REQUEST = "bad_request"
    UNAUTHORIZED = "unauthorized"
    NOT_FOUND = "not_found"
    BUSY = "busy"
    WORKSPACE_NOT_FOUND = "workspace_not_found"
    AGENT_UNAVAILABLE = "agent_unavailable"
    INVALID_SETTING = "invalid_setting"
    UNSUPPORTED_TOOLS = "unsupported_tools"
    CHAT_IN_USE = "chat_in_use"
    DATABASE_UNAVAILABLE = "database_unavailable"


class DeletionKind(enum.StrEnum):
    """What a deletion removes. USER: the sessions, the chats and the workspace folders of a user."""
    USER = "user"
    CHAT = "chat"
    SESSION = "session"


class StatusKind(enum.StrEnum):
    ACTIVITY = "activity"
    RETRY = "retry"         # the agent waits to try a failed request to its model again


class NoticeKind(enum.StrEnum):
    LIFECYCLE = "lifecycle"
    COMMAND_FAILED = "command_failed"
    COMMAND_DROPPED = "command_dropped"
    BACKGROUND_RESULT = "background_result"


class LogLevel(enum.StrEnum):
    ERROR = "ERROR"
    WARNING = "WARNING"
    INFO = "INFO"
    DEBUG = "DEBUG"


@dataclass(frozen=True)
class AgentInfo:
    """One item of ``AgentList``."""
    name: str
    provider: Provider
    container_state: ContainerState
    agent_state: AgentState
    version: str


@dataclass(frozen=True)
class AgentResult:
    agent: str
    container_state: ContainerState


@dataclass(frozen=True)
class ConfigValue:
    key: str
    value: JsonValue


@dataclass(frozen=True)
class ConfigSetResult:
    key: str
    value: JsonValue
    applied: Applied


@dataclass(frozen=True)
class ToolPolicy:
    """The tools of a session, by the tool names of the agent. allow None: each tool. deny wins over allow."""

    allow: tuple[str, ...] | None = None
    deny: tuple[str, ...] = ()

    def to_json(self) -> JsonObject:
        return {"allow": list(self.allow) if self.allow is not None else None, "deny": list(self.deny)}


@dataclass(frozen=True)
class NewChat:
    """A new chat in a workspace below the user root. Without ``effort``: the DEFAULT_EFFORT of the agent.

    ``force`` makes the user root and the workspace folder if they do not exist.
    """

    workspace: str
    model: str
    effort: str | None = None
    force: bool = False

    def to_json(self) -> JsonObject:
        body: JsonObject = {"workspace": self.workspace, "model": self.model, "force": self.force}
        if self.effort is not None:
            body["effort"] = self.effort
        return body


@dataclass(frozen=True)
class ExistingChat:
    """An existing chat of the user, by its ID."""

    chat: str

    def to_json(self) -> JsonObject:
        return {"chat": self.chat}


# The chat of a new session or the new current chat of a session.
type ChatChoice = NewChat | ExistingChat


@dataclass(frozen=True)
class Chat:
    """A stored chat of one user in one workspace. ``session``: the session that has it as current chat, or None."""
    id: str
    agent: str
    user_id: str
    workspace: str
    workspace_path: str
    model: str
    effort: str
    title: str | None
    created_at: datetime.datetime
    last_modified: datetime.datetime
    session: str | None


@dataclass(frozen=True)
class Session:
    """A session of one client and one user. ``chat`` is its current chat."""
    id: str
    agent: str
    client: str
    user_id: str
    state: SessionState
    tools: ToolPolicy
    chat: Chat


@dataclass(frozen=True)
class Deletion:
    """A deletion that the broker stored and that the agent did not confirm yet. The broker repeats it.

    ``target`` is the user ID, the chat ID or the session ID.
    """
    id: int
    agent: str
    kind: DeletionKind
    target: str
    created_at: datetime.datetime
    attempts: int
    last_error: str | None


@dataclass(frozen=True)
class ModelInfo:
    id: str
    name: str


@dataclass(frozen=True)
class ModelList:
    models: tuple[ModelInfo, ...]
    default: str  # DEFAULT_MODEL of the agent: the starting value of a client


@dataclass(frozen=True)
class EffortList:
    efforts: tuple[str, ...]
    default: str  # DEFAULT_EFFORT of the agent: the effort of a new chat that gives none


@dataclass(frozen=True)
class CommandAccepted:
    id: str
    status: CommandStatus


@dataclass(frozen=True)
class SessionResult:
    session_state: SessionState


@dataclass(frozen=True)
class StateEvent:
    agent: str
    session: str
    state: SessionState


@dataclass(frozen=True)
class StatusEvent:
    """A status of a session. ``attempt`` and ``retry_at`` are set only for the kind ``retry``. The broker gives
    the language of the text; it is None only in an object that a test makes."""
    agent: str
    session: str
    kind: StatusKind
    text: str
    attempt: int | None = None                      # the number of the next try; the first try is 1
    retry_at: datetime.datetime | None = None       # the time of the next try, in UTC
    language: str | None = None                     # the language of the text, from the broker


@dataclass(frozen=True)
class ReplyEvent:
    agent: str
    session: str
    command_id: str
    message: str
    language: str


@dataclass(frozen=True)
class NoticeEvent:
    """``session`` is None in an event of the broker stream. The broker gives the language of the text."""
    agent: str
    session: str | None
    kind: NoticeKind
    command_id: str | None
    text: str
    language: str


@dataclass(frozen=True)
class LogEvent:
    agent: str
    component: str
    level: LogLevel
    time: str
    message: str


@dataclass(frozen=True)
class ChatEvent:
    """The new current chat of a session."""
    agent: str
    session: str
    chat: Chat


@dataclass(frozen=True)
class InvalidEvent:
    """An event of a stream that does not agree with the schema. The stream continues."""
    event: str
    data: str
    error: MessageError


type SessionEvent = StateEvent | StatusEvent | ReplyEvent | NoticeEvent | ChatEvent
type BrokerEvent = NoticeEvent | LogEvent

SESSION_EVENTS: frozenset[str] = frozenset({"state", "status", "reply", "notice", "chat"})
BROKER_EVENTS: frozenset[str] = frozenset({"notice", "log"})


# --- Typed access to a checked body ------------------------------------------------

def _object(name: str, value: JsonValue) -> JsonObject:
    if not isinstance(value, dict):
        raise MessageError(f"{name}: the message is not an object")
    return value


def _str(body: JsonObject, key: str) -> str:
    value = body.get(key)
    if not isinstance(value, str):
        raise MessageError(f"{key}: not a string")
    return value


def _int(body: JsonObject, key: str) -> int:
    value = body.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise MessageError(f"{key}: not an integer")
    return value


def _opt_str(body: JsonObject, key: str) -> str | None:
    value = body.get(key)
    if value is not None and not isinstance(value, str):
        raise MessageError(f"{key}: not a string or null")
    return value


def _time(body: JsonObject, key: str) -> datetime.datetime:
    try:
        return messages.parse_date_time(_str(body, key))
    except ValueError as exc:
        raise MessageError(f"{key}: {exc}") from None


def _checked(name: str, body: JsonValue) -> JsonObject:
    return _object(name, messages.validate(name, body))


def _agent(item: JsonObject) -> AgentInfo:
    return AgentInfo(
        name=_str(item, "name"), provider=Provider(_str(item, "provider")),
        container_state=ContainerState(_str(item, "container_state")),
        agent_state=AgentState(_str(item, "agent_state")), version=_str(item, "version"))


def _names(value: JsonValue, key: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise MessageError(f"{key}: not a list of strings")
    return tuple(item for item in value if isinstance(item, str))


def _tools(item: JsonObject) -> ToolPolicy:
    tools = _object("tools", item.get("tools"))
    allow = tools.get("allow")
    return ToolPolicy(allow=None if allow is None else _names(allow, "tools.allow"),
                      deny=_names(tools.get("deny"), "tools.deny"))


def _chat(item: JsonObject) -> Chat:
    return Chat(
        id=_str(item, "id"), agent=_str(item, "agent"), user_id=_str(item, "user_id"), workspace=_str(item, "workspace"),
        workspace_path=_str(item, "workspace_path"), model=_str(item, "model"), effort=_str(item, "effort"),
        title=_opt_str(item, "title"), created_at=_time(item, "created_at"),
        last_modified=_time(item, "last_modified"), session=_opt_str(item, "session"))


def _session(item: JsonObject) -> Session:
    return Session(
        id=_str(item, "id"), agent=_str(item, "agent"), client=_str(item, "client"), user_id=_str(item, "user_id"),
        state=SessionState(_str(item, "state")), tools=_tools(item), chat=_chat(_object("chat", item.get("chat"))))


def _items(body: JsonObject, key: str) -> list[JsonObject]:
    value = body.get(key)
    if not isinstance(value, list):
        raise MessageError(f"{key}: not a list")
    return [_object(key, item) for item in value]


def parse_agent_list(body: JsonValue) -> list[AgentInfo]:
    return [_agent(item) for item in _items(_checked("AgentList", body), "agents")]


def parse_agent_result(body: JsonValue) -> AgentResult:
    checked = _checked("AgentResult", body)
    return AgentResult(agent=_str(checked, "agent"), container_state=ContainerState(_str(checked, "container_state")))


def parse_config_values(body: JsonValue) -> list[ConfigValue]:
    return [ConfigValue(key=_str(item, "key"), value=item["value"])
            for item in _items(_checked("ConfigValues", body), "values")]


def parse_config_value(body: JsonValue) -> ConfigValue:
    checked = _checked("ConfigValue", body)
    return ConfigValue(key=_str(checked, "key"), value=checked["value"])


def parse_config_set_result(body: JsonValue) -> ConfigSetResult:
    checked = _checked("ConfigSetResult", body)
    return ConfigSetResult(key=_str(checked, "key"), value=checked["value"], applied=Applied(_str(checked, "applied")))


def parse_session(body: JsonValue) -> Session:
    return _session(_checked("Session", body))


def parse_session_list(body: JsonValue) -> list[Session]:
    return [_session(item) for item in _items(_checked("SessionList", body), "sessions")]


def parse_chat(body: JsonValue) -> Chat:
    return _chat(_checked("Chat", body))


def parse_chat_list(body: JsonValue) -> list[Chat]:
    return [_chat(item) for item in _items(_checked("ChatList", body), "chats")]


def parse_workspace_list(body: JsonValue) -> list[str]:
    return list(_names(_checked("WorkspaceList", body).get("workspaces"), "workspaces"))


def _deletion(item: JsonObject) -> Deletion:
    return Deletion(
        id=_int(item, "id"), agent=_str(item, "agent"), kind=DeletionKind(_str(item, "kind")),
        target=_str(item, "target"), created_at=_time(item, "created_at"), attempts=_int(item, "attempts"),
        last_error=_opt_str(item, "last_error"))


def parse_deletion_answer(body: JsonValue) -> Deletion | None:
    """The answer of a delete call: a ``Deletion`` that is open, or None for an answer with no body."""
    return None if body is None else _deletion(_checked("Deletion", body))


def parse_deletion_list(body: JsonValue) -> list[Deletion]:
    return [_deletion(item) for item in _items(_checked("DeletionList", body), "deletions")]


def parse_model_list(body: JsonValue) -> ModelList:
    checked = _checked("ModelList", body)
    return ModelList(models=tuple(ModelInfo(id=_str(item, "id"), name=_str(item, "name"))
                                  for item in _items(checked, "models")), default=_str(checked, "default"))


def parse_effort_list(body: JsonValue) -> EffortList:
    checked = _checked("EffortList", body)
    return EffortList(efforts=_names(checked.get("efforts"), "efforts"), default=_str(checked, "default"))


def parse_command_accepted(body: JsonValue) -> CommandAccepted:
    checked = _checked("CommandAccepted", body)
    return CommandAccepted(id=_str(checked, "id"), status=CommandStatus(_str(checked, "status")))


def parse_session_result(body: JsonValue) -> SessionResult:
    return SessionResult(session_state=SessionState(_str(_checked("SessionResult", body), "session_state")))


def parse_error(body: JsonValue) -> tuple[ErrorCode, str] | None:
    """The error value and the text of an ``ErrorResponse``. None if the body is no ErrorResponse."""
    try:
        checked = _checked("ErrorResponse", body)
    except MessageError:
        return None
    return ErrorCode(_str(checked, "error")), _str(checked, "message")


def parse_event(event: str, body: JsonValue) -> StateEvent | StatusEvent | ReplyEvent | NoticeEvent | LogEvent | ChatEvent:
    """Make the typed object of a checked event body. ``event`` is the SSE event type."""
    checked = _object(event, messages.validate_event(event, body))
    agent = _str(checked, "agent")
    if event == "state":
        return StateEvent(agent=agent, session=_str(checked, "session"), state=SessionState(_str(checked, "state")))
    if event == "status":
        kind = StatusKind(_str(checked, "kind"))
        retry = kind is StatusKind.RETRY
        return StatusEvent(agent=agent, session=_str(checked, "session"), kind=kind, text=_str(checked, "text"),
                           attempt=_int(checked, "attempt") if retry else None,
                           retry_at=_time(checked, "retry_at") if retry else None,
                           language=_str(checked, "language"))
    if event == "reply":
        return ReplyEvent(agent=agent, session=_str(checked, "session"), command_id=_str(checked, "command_id"),
                          message=_str(checked, "message"), language=_str(checked, "language"))
    if event == "chat":
        return ChatEvent(agent=agent, session=_str(checked, "session"), chat=_chat(_object("chat", checked.get("chat"))))
    if event == "notice":
        return NoticeEvent(agent=agent, session=_opt_str(checked, "session"), kind=NoticeKind(_str(checked, "kind")),
                           command_id=_opt_str(checked, "command_id"), text=_str(checked, "text"),
                           language=_str(checked, "language"))
    return LogEvent(agent=agent, component=_str(checked, "component"), level=LogLevel(_str(checked, "level")),
                    time=_str(checked, "time"), message=_str(checked, "message"))


def decode_json(text: str) -> JsonValue:
    """Decode the ``data`` of an event. Raise MessageError for text that is not JSON."""
    try:
        value: JsonValue = json.loads(text)
    except json.JSONDecodeError as exc:
        raise MessageError(f"the data is not JSON: {exc}") from None
    except RecursionError:
        raise MessageError("the data is not JSON: too many levels") from None
    return value


def parse_session_event(event: str, data: str) -> SessionEvent:
    """Parse an event of a session stream. Each event of this stream must have ``session``."""
    if event not in SESSION_EVENTS:
        raise MessageError(f"the event type '{event}' is not an event of a session stream")
    parsed = parse_event(event, decode_json(data))
    if isinstance(parsed, LogEvent):
        raise MessageError("a log event is not an event of a session stream")
    if parsed.session is None:
        raise MessageError(f"{event}: an event of a session stream needs the field session")
    return parsed


def parse_broker_event(event: str, data: str) -> BrokerEvent:
    """Parse an event of the broker stream."""
    if event not in BROKER_EVENTS:
        raise MessageError(f"the event type '{event}' is not an event of the broker stream")
    parsed = parse_event(event, decode_json(data))
    if not isinstance(parsed, (NoticeEvent, LogEvent)):
        raise MessageError(f"the event type '{event}' is not an event of the broker stream")
    return parsed
