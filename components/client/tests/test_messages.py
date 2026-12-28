"""The message schema: the file, its references, and an example of each message."""
import copy
import datetime
import json
import uuid
from importlib import resources

import pytest
from jsonschema import Draft202012Validator

from gustav_agent_broker_client import messages, models
from gustav_agent_broker_client.jsontypes import JsonObject, JsonValue

CID = str(uuid.uuid4())
CHAT: JsonObject = {
    "id": "chat_1", "agent": "claude", "user_id": "anna", "workspace": "x", "workspace_path": "/repo/anna/x",
    "model": "opus", "effort": "medium", "title": "Chat", "created_at": "2026-11-16T10:00:00Z",
    "last_modified": "2026-11-16T10:05:00Z", "session": "ses_1",
}
SESSION: JsonObject = {
    "id": "ses_1", "agent": "claude", "client": "voice", "user_id": "anna", "state": "idle",
    "tools": {"allow": None, "deny": []}, "chat": CHAT,
}
AGENT: JsonObject = {
    "name": "claude", "provider": "agent_api", "container_state": "running", "agent_state": "ok", "version": "1.0",
}
SCOPE: JsonObject = {"agent": "claude", "session": "ses_1"}


def without(body: JsonObject, key: str) -> JsonObject:
    result = copy.deepcopy(body)
    del result[key]
    return result


def with_value(body: JsonObject, key: str, value: JsonValue) -> JsonObject:
    result = copy.deepcopy(body)
    result[key] = value
    return result


# Each message has valid examples and invalid examples.
DELETION: JsonObject = {
    "id": 1, "agent": "claude", "kind": "user", "target": "anna", "created_at": "2026-11-16T10:00:00Z", "attempts": 2,
    "last_error": "the agent is not reachable"}
VALID: dict[str, list[JsonValue]] = {
    "SessionState": ["idle", "working", "stopped"],
    "Language": ["en", "pl"],
    "ContainerState": ["running", "exited", "restarting", "paused", "created", "dead", "missing"],
    "AgentState": ["ok", "unreachable"],
    "UtcDateTime": ["2026-11-16T10:00:00Z", "2026-11-16T10:00:00.123456+00:00", "2016-12-31T23:59:60Z",
                    "2026-11-16T23:59:59.123456789Z"],
    "UserId": ["anna", "a", "user_2-b", "x" * 32, "0"],
    "CommandRequest": [{"id": CID, "text": "hi"}, {"id": CID, "text": "hi", "mode": "voice"}],
    "CommandAccepted": [{"id": CID, "status": "accepted"}, {"id": CID, "status": "duplicate"}],
    "ConfigSetRequest": [{"value": 1}, {"value": None}],
    "ConfigValue": [{"key": "claude.model", "value": "opus"}],
    "ConfigValues": [{"values": []}, {"values": [{"key": "a.b", "value": [1, 2]}]}],
    "ConfigSetResult": [{"key": "a", "value": 1, "applied": "now"}, {"key": "a", "value": 1, "applied": "at_restart"}],
    "AgentList": [{"agents": []}, {"agents": [
        AGENT, with_value(AGENT, "provider", "opencode"),
        {**AGENT, "container_state": "missing", "agent_state": "unreachable"}]}],
    "AgentResult": [{"agent": "claude", "container_state": "running"}, {"agent": "claude", "container_state": "exited"}],
    "AgentStatus": [{"uptime_s": 0, "version": "1.0", "open_sessions": 2}],
    "SessionCreateRequest": [
        {"client": "voice", "user_id": "anna", "workspace": "x", "model": "opus"},
        {"client": "voice", "user_id": "anna", "workspace": "x", "force": True, "model": "sonnet", "effort": "high",
         "tools": {"allow": ["WebSearch", "WebFetch"], "deny": []}, "instructions": "Speak short."},
        {"client": "voice", "user_id": "anna", "chat": "chat_1"},
        {"client": "voice", "user_id": "anna", "chat": "chat_1", "tools": {"allow": None, "deny": []}}],
    "ChatSelectRequest": [{"chat": "chat_1"}, {"workspace": "x", "model": "opus"},
                          {"workspace": "y", "model": "opus", "effort": "low", "force": True}],
    "ToolPolicy": [{"allow": None, "deny": []}, {"allow": [], "deny": ["Bash"]}, {"allow": ["webfetch"], "deny": []}],
    "SessionSettingsRequest": [{"model": "sonnet"}, {"effort": "low"}, {"model": "opus", "effort": "max"}],
    "ModelList": [{"models": [], "default": "opus"}, {"models": [{"id": "opus", "name": "Claude Opus"}], "default": "opus"}],
    "EffortList": [{"efforts": ["auto"], "default": "auto"}, {"efforts": ["low", "medium"], "default": "medium"}],
    "Chat": [CHAT, with_value(CHAT, "session", None), with_value(CHAT, "title", None)],
    "ChatList": [{"chats": []}, {"chats": [CHAT, with_value(CHAT, "session", None)]}],
    "WorkspaceList": [{"workspaces": []}, {"workspaces": ["x", "y z"]}],
    "DeletionKind": ["user", "chat", "session"],
    "Deletion": [DELETION, with_value(DELETION, "last_error", None), with_value(DELETION, "kind", "session")],
    "DeletionList": [{"deletions": []}, {"deletions": [DELETION]}],
    "Session": [SESSION, with_value(SESSION, "state", "working")],
    "SessionList": [{"sessions": []}, {"sessions": [SESSION]}],
    "SessionResult": [{"session_state": "idle"}],
    "ErrorResponse": [
        {"error": error, "message": "text"} for error in (
            "bad_request", "unauthorized", "not_found", "busy", "workspace_not_found", "agent_unavailable",
            "invalid_setting", "unsupported_tools", "chat_in_use")],
    "StateEvent": [{**SCOPE, "state": "working"}],
    "StatusEvent": [{**SCOPE, "kind": "activity", "text": "Reading a file", "language": "en"},
                    {**SCOPE, "kind": "retry", "text": "Timed out", "attempt": 2, "retry_at": "2026-11-16T10:00:00Z",
                     "language": "en"}],
    "ReplyEvent": [{**SCOPE, "command_id": CID, "message": "Done", "language": "en"}],
    "NoticeEvent": [
        {**SCOPE, "kind": "command_failed", "command_id": CID, "text": "Failed", "language": "en"},
        {**SCOPE, "kind": "command_dropped", "command_id": None, "text": "Dropped", "language": "en"},
        {**SCOPE, "kind": "lifecycle", "command_id": None, "text": "New chat", "language": "en"},
        {**SCOPE, "kind": "background_result", "command_id": None, "text": "Oto dowcip.", "language": "pl"},
        {"agent": "claude", "kind": "lifecycle", "command_id": None, "text": "Container started", "language": "en"},
    ],
    "LogEvent": [{"agent": "claude", "component": "api", "level": "INFO", "time": "10:00:00", "message": "up"}],
    "ChatEvent": [{**SCOPE, "chat": CHAT}],
    # The events of the agent API: the field agent is optional.
    "AgentApiStateEvent": [{"session": "ses_1", "state": "working"}, {**SCOPE, "state": "idle"}],
    "AgentApiStatusEvent": [{"session": "ses_1", "kind": "activity", "text": "Reading a file"},
                            {"session": "ses_1", "kind": "activity", "text": "x", "language": "en"},
                            {"session": "ses_1", "kind": "retry", "text": "x", "attempt": 4,
                             "retry_at": "2026-11-16T10:00:00+00:00"}],
    "AgentApiReplyEvent": [{"session": "ses_1", "command_id": CID, "message": "Done"}],
    "AgentApiNoticeEvent": [
        {"session": "ses_1", "kind": "command_failed", "command_id": CID, "text": "Failed"},
        {"session": "ses_1", "kind": "background_result", "command_id": None, "text": "Here is the joke."},
        {"kind": "lifecycle", "command_id": None, "text": "Started"},
        {"agent": "claude", "kind": "lifecycle", "command_id": None, "text": "Started"},
    ],
    "AgentApiLogEvent": [{"component": "api", "level": "INFO", "time": "10:00:00", "message": "up"}],
    "AgentApiChatEvent": [{"session": "ses_1", "chat": CHAT}, {**SCOPE, "chat": with_value(CHAT, "agent", "local")}],
}
INVALID: dict[str, list[JsonValue]] = {
    "SessionState": ["busy", ""],
    "Language": ["eng", "E1"],
    "ContainerState": ["stopped", "removing", ""],
    "AgentState": ["ready", "ok "],
    "UtcDateTime": ["2026-11-16T12:00:00+02:00", "2026-11-16 10:00Z", "yesterday", "2026-13-40T10:00:00Z", 1,
                    "2026-11-16T24:00:00Z", "2026-11-16T10:60:00Z", "2026-11-16T10:00:61Z", "2026-11-16T10:00:00Z\n",
                    "2026-02-30T10:00:00Z", "2026-11-16T10:00:00", "2026-11-16T10:00:00.Z", "20261116T100000Z"],
    "CommandRequest": [{"id": "not-a-uuid", "text": "hi"}, {"id": CID, "text": ""}, {"id": CID, "text": "x", "extra": 1}],
    "CommandAccepted": [{"id": CID, "status": "done"}, {"id": CID}],
    "ConfigSetRequest": [{}, {"value": 1, "extra": 1}],
    "ConfigValue": [{"key": "a"}, {"value": 1}],
    "ConfigValues": [{}, {"values": [{"key": "a"}]}],
    "ConfigSetResult": [{"key": "a", "value": 1, "applied": "later"}, {"key": "a", "value": 1}],
    "AgentList": [
        {}, {"agents": [without(AGENT, "version")]}, {"agents": [with_value(AGENT, "provider", "other")]},
        {"agents": [with_value(AGENT, "container_state", "up")]}, {"agents": [with_value(AGENT, "agent_state", "ready")]}],
    "AgentResult": [
        {"agent": "claude"}, {"agent": "claude", "container_state": 1}, {"container_state": "running"},
        {"agent": "claude", "container_state": "stopped"}],
    "AgentStatus": [{"uptime_s": -1, "version": "1.0", "open_sessions": 2}, {"uptime_s": 0, "version": "1.0"}],
    "UserId": ["", "Anna", "a b", "x" * 33, "a/b", "anna\n", "ann\u00e4", 7, None],
    "SessionCreateRequest": [
        {"user_id": "anna", "workspace": "x", "model": "opus"}, {"client": "voice", "user_id": "anna", "model": "opus"},
        {"client": "voice", "workspace": "x", "model": "opus"},                                  # no user
        {"client": "voice", "user_id": "Anna", "workspace": "x", "model": "opus"},
        {"client": "voice", "user_id": "anna", "workspace": "x", "force": "yes", "model": "opus"},
        {"client": "", "user_id": "anna", "workspace": "x", "model": "opus"},
        {"client": "voice", "user_id": "anna", "workspace": "x"},
        {"client": "voice", "user_id": "anna", "workspace": "x", "model": ""},
        {"client": "voice", "user_id": "anna", "workspace": "x", "model": "opus", "tools": {"allow": ["a"]}},
        {"client": "voice", "user_id": "anna"},                                                     # no chat
        {"client": "voice", "user_id": "anna", "chat": "chat_1", "workspace": "x", "model": "opus"},
        {"client": "voice", "user_id": "anna", "chat": "chat_1", "force": True},
        {"client": "voice", "user_id": "anna", "chat": ""}],
    "ChatSelectRequest": [{}, {"chat": ""}, {"workspace": "x"}, {"chat": "c", "effort": "low"},
                          {"chat": "c", "workspace": "x", "model": "opus"}, {"chat": "c", "user_id": "anna"},
                          {"workspace": "x", "model": "opus", "instructions": "x"}],
    "ToolPolicy": [{"allow": None}, {"deny": []}, {"allow": "all", "deny": []}, {"allow": ["a", "a"], "deny": []}],
    "SessionSettingsRequest": [{}, {"model": ""}, {"model": "opus", "tools": None}],
    "ModelList": [{"models": []}, {"models": [{"id": "opus"}], "default": "opus"}],
    "EffortList": [{"efforts": [], "default": "auto"}, {"efforts": ["auto"]}],
    "Chat": [
        without(CHAT, "model"), with_value(CHAT, "effort", ""), without(CHAT, "agent"), without(CHAT, "user_id"),
        with_value(CHAT, "user_id", "Anna"), without(CHAT, "session"), with_value(CHAT, "session", ""),
        without(CHAT, "title"), with_value(CHAT, "created_at", "2026-11-16T11:00:00+01:00"),
        with_value(CHAT, "last_modified", "16.11.2026 10:05"), with_value(CHAT, "workspace", ""),
        with_value(CHAT, "client", "voice")],
    "ChatList": [{}, {"chats": [without(CHAT, "id")]}],
    "WorkspaceList": [{}, {"workspaces": [""]}, {"workspaces": ["x", "x"]}],
    "DeletionKind": ["workspace", None],
    "Deletion": [without(DELETION, "last_error"), with_value(DELETION, "id", 0), with_value(DELETION, "kind", "agent"),
                 with_value(DELETION, "attempts", -1), with_value(DELETION, "target", "")],
    "DeletionList": [{}, {"deletions": [without(DELETION, "agent")]}],
    "Session": [
        without(SESSION, "chat"), with_value(SESSION, "chat", without(CHAT, "model")), without(SESSION, "tools"),
        without(SESSION, "agent"), with_value(SESSION, "state", "busy"), with_value(SESSION, "client", None),
        without(SESSION, "user_id"), with_value(SESSION, "user_id", "Anna"), with_value(SESSION, "model", "opus"),
        with_value(SESSION, "workspace", "x")],
    "SessionList": [{}, {"sessions": [without(SESSION, "id")]}],
    "SessionResult": [{}, {"session_state": "busy"}],
    "ErrorResponse": [{"error": "unknown", "message": "x"}, {"error": "busy"}],
    "StateEvent": [{"state": "idle"}, without({**SCOPE, "state": "idle"}, "session"), {**SCOPE, "state": "busy"}],
    "StatusEvent": [{"kind": "activity", "text": "x"}, {**SCOPE, "kind": "other", "text": "x", "language": "en"},
                    {**SCOPE, "kind": "activity", "text": "x"},                                              # no language
                    {**SCOPE, "kind": "retry", "text": "x", "attempt": 2, "retry_at": "2026-11-16T10:00:00Z"}],  # no language
    "ReplyEvent": [
        {"command_id": CID, "message": "Done", "language": "en"},
        {**SCOPE, "command_id": CID, "message": "Done"}],
    "NoticeEvent": [
        {"kind": "lifecycle", "command_id": None, "text": "x"},
        {"agent": "claude", "kind": "command_failed", "command_id": CID, "text": "x"},
        {**SCOPE, "kind": "other", "command_id": None, "text": "x", "language": "en"},
        {**SCOPE, "kind": "lifecycle", "command_id": None, "text": "x"}],                         # no language
    "LogEvent": [
        {"component": "api", "level": "INFO", "time": "10:00:00", "message": "up"},
        {"agent": "claude", "component": "api", "level": "LOUD", "time": "10:00:00", "message": "up"}],
    "ChatEvent": [{"session": "ses_1", "chat": CHAT}, {**SCOPE}, {**SCOPE, "chat": without(CHAT, "id")},
                  {**SCOPE, "chat": CHAT, "language": "en"}],
    "AgentApiStateEvent": [{"state": "idle"}, {"session": "ses_1", "state": "busy"},
                           {"session": "ses_1", "state": "idle", "extra": 1}],
    "AgentApiStatusEvent": [
        {"session": "ses_1", "kind": "other", "text": "x"}, {"kind": "activity", "text": "x"},
        {"session": "ses_1", "kind": "retry", "text": "x"},                                       # no attempt, no time
        {"session": "ses_1", "kind": "retry", "text": "x", "attempt": 1, "retry_at": "2026-11-16T10:00:00Z"},
        {"session": "ses_1", "kind": "retry", "text": "x", "attempt": 2, "retry_at": "2026-11-16T11:00:00+01:00"},
        {"session": "ses_1", "kind": "activity", "text": "x", "attempt": 2}],                     # only for retry
    "AgentApiReplyEvent": [{"session": "ses_1", "command_id": CID, "message": "Done", "language": "en"},
                           {"session": "ses_1", "command_id": CID}],
    "AgentApiNoticeEvent": [
        {"kind": "command_failed", "command_id": CID, "text": "x"}, {"kind": "lifecycle", "text": "x"},
        {"kind": "background_result", "command_id": None, "text": "x"}],                         # no session
    "AgentApiLogEvent": [{"component": "api", "level": "LOUD", "time": "10:00:00", "message": "up"},
                         {"agent": "", "component": "api", "level": "INFO", "time": "10:00:00", "message": "up"}],
    "AgentApiChatEvent": [{"chat": CHAT}, {"session": "ses_1"}, {"session": "ses_1", "chat": CHAT, "extra": 1}],
}


def test_every_message_has_examples() -> None:
    names = set(messages.message_names())
    assert set(VALID) == names
    assert set(INVALID) == names
    assert all(VALID[n] and INVALID[n] for n in names)


@pytest.mark.parametrize("name", sorted(VALID))
def test_valid_examples(name: str) -> None:
    for example in VALID[name]:
        assert messages.validate(name, example) == example


@pytest.mark.parametrize("name", sorted(INVALID))
def test_invalid_examples(name: str) -> None:
    for example in INVALID[name]:
        with pytest.raises(messages.MessageError):
            messages.validate(name, example)


def test_the_changes_of_the_design() -> None:
    names = set(messages.message_names())
    assert {"SessionCreateRequest", "Session", "SessionList", "AgentList", "AgentResult", "AgentStatus", "Chat",
            "ChatList", "ChatSelectRequest", "UserId", "ChatEvent", "AgentApiChatEvent"} <= names
    assert not names & {"RestartResult", "ServerStatus"}
    assert messages.schema()["$id"] == "agent_broker/messages"


def test_schema_is_a_valid_draft_2020_12_schema() -> None:
    Draft202012Validator.check_schema(messages.schema())
    assert messages.schema()["$schema"] == "https://json-schema.org/draft/2020-12/schema"


def references(node: JsonValue) -> list[str]:
    """Each $ref value in a JSON value."""
    found: list[str] = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                found.append(value)
            else:
                found.extend(references(value))
    elif isinstance(node, list):
        for item in node:
            found.extend(references(item))
    return found


def test_each_reference_resolves() -> None:
    root = messages.schema()
    refs = references(root)
    assert refs
    for ref in refs:
        assert ref.startswith("#/"), ref
        node: JsonValue = root
        for part in ref[2:].split("/"):
            assert isinstance(node, dict) and part in node, f"{ref} does not resolve"
            node = node[part]


def test_events_map_to_messages() -> None:
    body: JsonObject = {**SCOPE, "state": "idle"}
    assert messages.validate_event("state", body) == body
    with pytest.raises(messages.MessageError):
        messages.validate_event("bogus", {})
    with pytest.raises(messages.MessageError):
        messages.validate_event("state", {"state": "idle"})   # a session event needs agent and session


def test_agent_events_need_no_agent_and_broker_events_need_it() -> None:
    """an agent does not send agent; the broker adds it."""
    upstream: JsonObject = {"session": "ses_1", "state": "idle"}
    assert messages.validate_agent_event("state", upstream) == upstream
    with pytest.raises(messages.MessageError):
        messages.validate_event("state", upstream)
    assert messages.validate_event("state", {**upstream, "agent": "claude"})
    assert set(messages.AGENT_EVENT_SCHEMAS) == set(messages.EVENT_SCHEMAS)
    with pytest.raises(messages.MessageError):
        messages.validate_agent_event("bogus", {})
    with pytest.raises(messages.MessageError):
        models.parse_session_event("state", '{"session": "ses_1", "state": "idle"}')   # the library is strict


def test_error_body() -> None:
    assert messages.error_body("agent_unavailable", "down") == {"error": "agent_unavailable", "message": "down"}
    with pytest.raises(messages.MessageError):
        messages.error_body("nothing", "x")


def test_unknown_message_name() -> None:
    with pytest.raises(KeyError):
        messages.validate("Nothing", {})


def test_schema_is_package_data() -> None:
    resource = resources.files("gustav_agent_broker_client").joinpath("messages.schema.json")
    assert resource.is_file()


def test_date_time_check_works_without_an_extra_package() -> None:
    assert messages.is_date_time("2026-11-16T10:00:00Z")
    assert messages.is_date_time("2026-11-16T10:00:00.5+00:00")
    assert messages.is_date_time("2026-11-16t10:00:00z")
    assert messages.is_date_time("2026-11-16T12:00:00+02:00")
    assert messages.is_date_time("2016-12-31T23:59:60Z")
    assert messages.is_date_time(1)   # the check applies only to a string
    for value in ["2026-11-16T25:00:00Z", "2026-11-16", "2026-11-16T24:00:00Z", "2026-11-16T10:00:00+00:60",
                  "2026-11-16T10:00:00+24:00", "2026-11-16T10:00:00Z\n", "\u0662\u0660\u0662\u0666-11-16T10:00:00Z"]:
        assert not messages.is_date_time(value), value


def test_leap_second_gives_a_session() -> None:
    session = models.parse_session(with_value(SESSION, "chat", with_value(CHAT, "created_at", "2016-12-31T23:59:60.5Z")))
    assert session.chat.created_at.isoformat() == "2016-12-31T23:59:59.500000+00:00"


def test_session_has_its_current_chat_and_a_chat_event_has_the_new_chat() -> None:
    session = models.parse_session(SESSION)
    assert (session.id, session.client, session.user_id, session.state) == ("ses_1", "voice", "anna", models.SessionState.IDLE)
    assert (session.chat.id, session.chat.user_id, session.chat.workspace, session.chat.session) == (
        "chat_1", "anna", "x", "ses_1")
    assert models.parse_chat_list({"chats": [with_value(CHAT, "session", None)]})[0].session is None
    event = models.parse_session_event("chat", '{"agent": "claude", "session": "ses_1", "chat": %s}' % json.dumps(CHAT))
    assert isinstance(event, models.ChatEvent) and event.chat == session.chat
    with pytest.raises(messages.MessageError):
        models.parse_broker_event("chat", json.dumps({**SCOPE, "chat": CHAT}))   # not an event of the broker stream


def test_user_id_check() -> None:
    assert messages.is_user_id("anna") and messages.is_user_id("a_b-9")
    assert not messages.is_user_id("anna\n") and not messages.is_user_id("") and not messages.is_user_id("x" * 33)


def test_summary_of_an_error_has_no_content_of_the_message() -> None:
    """A log line uses ``summary``: the text of the error can hold a value of the message."""
    with pytest.raises(messages.MessageError) as caught:
        messages.validate_agent_event("status", {"session": "ses_1", "kind": "activity", "text": {"private": 1}})
    assert "private" in str(caught.value)
    assert caught.value.summary == "AgentApiStatusEvent: text: the rule 'type' is not kept"
    with pytest.raises(messages.MessageError) as caught:
        messages.validate_event("bogus", {})
    assert caught.value.summary == str(caught.value)


def test_data_with_too_many_levels_is_a_message_error() -> None:
    with pytest.raises(messages.MessageError):
        models.decode_json("[" * 200_000)


def test_a_retry_status_gives_the_attempt_and_the_time() -> None:
    body: JsonObject = {**SCOPE, "kind": "retry", "text": "Timed out", "attempt": 3, "retry_at": "2026-11-16T10:00:05Z",
                        "language": "en"}
    event = models.parse_event("status", body)
    assert isinstance(event, models.StatusEvent)
    assert (event.kind, event.attempt, event.language) == (models.StatusKind.RETRY, 3, "en")
    assert event.retry_at == datetime.datetime(2026, 11, 16, 10, 0, 5, tzinfo=datetime.UTC)
    activity = models.parse_event("status", {**SCOPE, "kind": "activity", "text": "Reading", "language": "en"})
    assert isinstance(activity, models.StatusEvent) and activity.attempt is None and activity.retry_at is None
    assert activity.language == "en"
