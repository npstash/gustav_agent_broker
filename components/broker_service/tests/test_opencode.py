"""The provider opencode against a fake OpenCode 2.4.2."""
from __future__ import annotations

import asyncio
import shlex
import time
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine

import pytest
from fake_opencode import PASSWORD, FakeOpencode

from gustav_agent_broker_client.jsontypes import JsonObject, JsonValue
from gustav_agent_broker_service.errors import AgentError, AgentUnavailableError
from gustav_agent_broker_service.opencode import (OpencodeProvider, command_id, last_turn, message_id, mkdir_command,
                                                  permission_rules, shell_ended)
from gustav_agent_broker_service.provider import Event, UpstreamStream

type Test = Callable[[FakeOpencode, OpencodeProvider], Coroutine[object, object, None]]


ROOT = "/home/opencode/workspace"
USER = "example_user"
FOLDER = f"{ROOT}/{USER}/example_project"


def provider_for(fake: FakeOpencode) -> OpencodeProvider:
    return OpencodeProvider("opencode", fake.url, PASSWORD, 5.0, ROOT,
                            folder_wait=0.5, folder_poll=0.01, model_wait=0.3, model_list_wait=0.3,
                            model_poll=0.01, interrupt_wait=0.5, interrupt_poll=0.01)


def run(test: Test) -> None:
    async def main() -> None:
        fake = FakeOpencode()
        await fake.start()
        provider = provider_for(fake=fake)
        try:
            await test(fake, provider)
        finally:
            await provider.close()
            await fake.stop()
    asyncio.run(main())


def request(model: str = "cloudflare/@cf/openai/gpt-oss-20b", **extra: JsonValue) -> JsonObject:
    body: JsonObject = {"client": "example", "user_id": USER, "workspace": "example_project", "force": True,
                        "model": model}
    body.update(extra)
    return body


def new_chat(workspace: str = "other_project", model: str = "cloudflare/@cf/openai/gpt-oss-20b") -> JsonObject:
    return {"workspace": workspace, "force": True, "model": model}


def chat_of(session: JsonObject) -> str:
    """The ID of the current chat of a session: the ID of the session of OpenCode."""
    chat = session["chat"]
    assert isinstance(chat, dict)
    return str(chat["id"])


def chat_field(session: JsonObject, key: str) -> JsonValue:
    """A field of the current chat of a session."""
    chat = session["chat"]
    assert isinstance(chat, dict)
    return chat[key]


async def created(provider: OpencodeProvider, **extra: JsonValue) -> tuple[str, str]:
    """A new session: its ID and the ID of its chat."""
    body = request()
    body.update(extra)
    session = await provider.create_session(body)
    return str(session["id"]), chat_of(session)


def test_message_and_command_ids_map_both_ways() -> None:
    cid = str(uuid.uuid4())
    assert message_id(cid).startswith("msg_") and command_id(message_id(cid)) == cid
    assert command_id("msg_2078b330f001jq84ORwcQ5w3Vw") is None and command_id("other") is None


def test_permission_rules_of_a_tool_policy() -> None:
    env = [{"action": "read", "resource": "*.env", "effect": "deny"},
           {"action": "read", "resource": "*.env.*", "effect": "deny"}]
    assert permission_rules(None) == env
    assert permission_rules({"allow": None, "deny": ["shell"]}) == [
        {"action": "shell", "resource": "*", "effect": "deny"}, *env]
    assert permission_rules({"allow": ["webfetch", "websearch"], "deny": []}) == [
        {"action": "*", "resource": "*", "effect": "deny"}, {"action": "webfetch", "resource": "*", "effect": "allow"},
        {"action": "websearch", "resource": "*", "effect": "allow"}, *env]


def test_models_efforts_and_a_new_session() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        models = await provider.list_models()
        assert models["default"] == "cloudflare/@cf/openai/gpt-oss-20b"
        assert {"id": "ollama/qwen3:4b-instruct", "name": "Qwen3 4B"} in models["models"]  # type: ignore[operator]
        assert await provider.list_efforts() == {"efforts": ["auto"], "default": "auto"}
        policy: JsonObject = {"allow": ["webfetch", "websearch"], "deny": []}
        session = await provider.create_session(request(tools=policy, instructions="Speak short."))
        method, path, body = [r for r in fake.requests if r[:2] == ("POST", "/api/session")][-1]
        assert isinstance(body, dict)
        assert body["location"] == {"directory": FOLDER}
        assert body["model"] == {"id": "@cf/openai/gpt-oss-20b", "providerID": "cloudflare"}
        permissions = body["permissions"]
        assert isinstance(permissions, list) and permissions[0] == {"action": "*", "resource": "*", "effect": "deny"}
        metadata = body["metadata"]
        assert isinstance(metadata, dict) and set(metadata) == {"session"}
        data = metadata["session"]
        assert isinstance(data, dict)
        assert (data["id"], data["client"], data["user_id"], data["tools"], data["instructions"]) == (
            session["id"], "example", USER, policy, "Speak short.")
        chat = session["chat"]
        assert isinstance(chat, dict)
        assert str(session["id"]).startswith("bs_") and session["id"] != chat["id"]
        assert chat["model"] == "cloudflare/@cf/openai/gpt-oss-20b" and chat["effort"] == "auto"
        assert (chat["user_id"], chat["workspace"], chat["workspace_path"], chat["session"]) == (
            USER, "example_project", FOLDER, session["id"])
        assert session["tools"] == policy and session["client"] == "example" and session["user_id"] == USER
        assert session["agent"] == "opencode" and session["state"] == "idle" and chat["agent"] == "opencode"
        assert [s["id"] for s in await provider.list_sessions()] == [session["id"]]

    run(test)


def test_a_missing_folder_needs_force() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        with pytest.raises(AgentError) as info:
            await provider.create_session(request(force=False))
        assert info.value.status == 404 and info.value.body["error"] == "workspace_not_found" and not fake.sessions
        assert fake.shell_commands == []                          # without force, no folder is made
        await provider.create_session(request(force=True))
        assert FOLDER in fake.folders
        # One command makes the user root and the workspace folder.
        assert fake.shell_commands == [{"command": f"mkdir -p -- {FOLDER}"}]
        await provider.create_session(request(force=False))      # it exists now
        await provider.create_session(request(force=True))       # an existing folder needs no shell command
        assert len(fake.sessions) == 3 and len(fake.shell_commands) == 1
        checks = [(m, p) for m, p, _ in fake.requests if p == "/api/fs/list"]
        assert checks and all(m == "GET" for m, _ in checks)

    run(test)


def test_invalid_settings_and_workspaces_are_refused() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        for bad in (request("cloudflare/no-such-model"), request(effort="high")):
            with pytest.raises(AgentError) as info:
                await provider.create_session(bad)
            assert info.value.status == 400 and info.value.body["error"] == "invalid_setting"
        for workspace in ("a/b", ".", "/", "./", ""):
            with pytest.raises(AgentError) as info:
                await provider.create_session(request(workspace=workspace))
            assert info.value.status == 400 and info.value.body["error"] == "bad_request", workspace
        with pytest.raises(AgentError) as info:
            await provider.create_session(request(user_id="Not Valid"))
        assert info.value.status == 400
        assert not fake.sessions and fake.shell_commands == []

    run(test)


def test_settings_change_the_model_and_refuse_a_working_session() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        changed = await provider.set_session_settings(sid, {"model": "ollama/qwen3:4b-instruct"})
        assert chat_of(changed) == chat and chat_field(changed, "model") == "ollama/qwen3:4b-instruct"
        assert fake.requests[-2][1] == f"/api/session/{chat}/model"
        fake.sessions[chat]["time"] = {"created": 1, "busy": 3, "idle": 2}
        with pytest.raises(AgentError) as info:
            await provider.set_session_settings(sid, {"model": "cloudflare/@cf/openai/gpt-oss-20b"})
        assert info.value.status == 409

    run(test)


def test_commands_and_duplicates() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        assert await provider.send_command(sid, {"id": cid, "text": "hello"}) == {"id": cid, "status": "accepted"}
        assert fake.prompts[chat] == [{"id": message_id(cid), "text": "hello"}]
        assert await provider.send_command(sid, {"id": cid, "text": "hello"}) == {"id": cid, "status": "duplicate"}
        assert len(fake.prompts[chat]) == 1

    run(test)


def test_instructions_go_in_front_of_the_first_command_and_again_after_a_change() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider, instructions="Speak short.")
        texts: list[str] = []

        async def send(text: str) -> None:
            await provider.send_command(sid, {"id": str(uuid.uuid4()), "text": text})
            current = chat_of(await provider.get_session(sid))
            texts.append(str(fake.prompts[current][-1]["text"]))

        await send("one")
        await send("two")
        await provider.set_session_settings(sid, {"instructions": "Speak short."})     # the same: no change
        await send("three")
        await provider.set_session_settings(sid, {"instructions": "Speak long."})
        await send("four")
        await send("five")
        await provider.select_chat(sid, new_chat())                # the model of the new chat did not get them
        await send("six")
        await send("seven")
        assert texts == ["Speak short.\n\none", "two", "three", "Speak long.\n\nfour", "five", "Speak long.\n\nsix",
                         "seven"]
        plain, plain_chat = await created(provider)
        await provider.send_command(plain, {"id": str(uuid.uuid4()), "text": "hello"})
        assert fake.prompts[plain_chat][-1]["text"] == "hello"

    run(test)


async def take(events: list[Event], stream_events: object, count: int) -> None:
    iterator = stream_events.__aiter__()  # type: ignore[attr-defined]
    while len(events) < count:
        events.append(await asyncio.wait_for(iterator.__anext__(), 5))


def test_the_session_stream_maps_the_events_of_opencode() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        reader = asyncio.create_task(take(events, stream.events(), 7))
        await asyncio.sleep(0.2)
        other: JsonObject = {"sessionID": "ses_other"}
        fake.emit("session.execution.started", other)                  # another chat: no event
        fake.emit("session.inbox.delivered", {"sessionID": chat, "inboxID": message_id(cid)})
        fake.emit("session.execution.started", {"sessionID": chat})
        fake.emit("session.tool.called", {"sessionID": chat, "id": "t1"})
        fake.emit("session.text.ended", {"sessionID": chat, "text": "PONG"})
        fake.emit("session.execution.succeeded", {"sessionID": chat})
        second = str(uuid.uuid4())
        fake.emit("session.inbox.delivered", {"sessionID": chat, "inboxID": message_id(second)})
        fake.emit("session.execution.failed", {"sessionID": chat, "error": {"message": "rate limit"}})
        await asyncio.wait_for(reader, 5)
        await stream.close()
        kinds = [e[0] for e in events]
        assert kinds == ["state", "state", "status", "reply", "state", "notice", "state"]
        assert events[0][1]["state"] == "idle" and events[1][1]["state"] == "working"
        assert events[3][1] == {"session": sid, "command_id": cid, "message": "PONG"}
        assert events[5][1]["kind"] == "command_failed" and events[5][1]["command_id"] == second

    run(test)


def test_a_new_stream_gives_the_last_reply_again() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        now = int(time.time() * 1000)
        fake.context[chat] = [{"id": message_id(cid), "type": "user", "text": "hi"},
                              {"id": "msg_a", "type": "assistant", "time": {"completed": now},
                               "content": [{"type": "reasoning", "text": "x"}, {"type": "text", "text": "Done"}]}]
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 2)
        await stream.close()
        assert events[1] == ("reply", {"session": sid, "command_id": cid, "message": "Done"})

    run(test)


def test_a_folder_name_is_one_quoted_word_of_the_shell_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        name = "it's $(touch x); `id` \"y\" && z"
        session = await provider.create_session(request(workspace=name))
        path = f"{ROOT}/{USER}/{name}"
        assert path in fake.folders and chat_field(session, "workspace_path") == path
        command = str(fake.shell_commands[0]["command"])
        assert shlex.split(command) == ["mkdir", "-p", "--", path]
        assert command == mkdir_command(path)

    run(test)


def test_a_workspace_name_with_a_control_character_is_refused() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        for name in ("a\nb", "a\x00b", "a\x7fb", "..", ".hidden", "a/b"):
            with pytest.raises(AgentError) as info:
                await provider.create_session(request(workspace=name))
            assert info.value.status == 400
        assert fake.shell_commands == [] and not fake.sessions

    run(test)


def test_another_answer_of_the_folder_check_is_an_error() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        fake.fs_status = 500
        with pytest.raises(AgentUnavailableError, match="fs/list"):
            await provider.create_session(request(force=True))
        assert fake.shell_commands == [] and not fake.sessions

    run(test)


def test_a_folder_that_mkdir_does_not_make_gives_workspace_not_found() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        fake.mkdir_works = False
        with pytest.raises(AgentError) as info:
            await provider.create_session(request(force=True))
        assert info.value.status == 404 and info.value.body["error"] == "workspace_not_found"
        assert len(fake.shell_commands) == 1 and not fake.sessions
        paths = [p for _, p, _ in fake.requests]
        assert "/api/shell/shl_1" in paths and "/api/shell/shl_1/output" in paths   # the wait ends at the shell end

    run(test)


def test_end_of_a_shell_command() -> None:
    assert shell_ended({"data": {"id": "s", "status": "exited"}})
    assert shell_ended({"data": {"id": "s", "state": "Completed"}})
    assert shell_ended({"data": {"id": "s", "exitCode": 1}})
    assert not shell_ended({"data": {"id": "s", "status": "running"}})
    assert not shell_ended({"data": {"id": "s", "exitCode": True}})
    assert not shell_ended({"data": None}) and not shell_ended(None)


def metadata(fake: FakeOpencode, chat: str) -> JsonObject:
    """The metadata of a chat at the fake OpenCode."""
    meta = fake.sessions[chat]["metadata"]
    assert isinstance(meta, dict)
    return meta


def busy(fake: FakeOpencode, chat: str) -> None:
    """Mark the fake chat as working: busy after the last idle."""
    times = fake.sessions[chat]["time"]
    assert isinstance(times, dict)
    times["busy"] = int(time.time() * 1000)


async def finish(fake: FakeOpencode, provider: OpencodeProvider, sid: str, chat: str,
                 emitted: list[tuple[str, JsonObject]], count: int) -> list[Event]:
    """Open a session stream, emit the events of OpenCode for the chat, and give ``count`` events of the stream."""
    stream = await provider.open_session_stream(sid)
    events: list[Event] = []
    reader = asyncio.create_task(take(events, stream.events(), count))
    await asyncio.sleep(0.2)
    for kind, data in emitted:
        fake.emit(kind, {"sessionID": chat, **data})
    await asyncio.wait_for(reader, 5)
    await stream.close()
    return events


def test_a_stream_that_opens_after_the_delivery_gives_the_reply() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        busy(fake, chat)       # OpenCode delivered the command before the stream opened: no inbox.delivered
        events = await finish(fake, provider, sid, chat, [("session.text.ended", {"text": "PONG"}),
                                                          ("session.execution.succeeded", {})], 3)
        assert events[0] == ("state", {"session": sid, "state": "working"})
        assert events[1] == ("reply", {"session": sid, "command_id": cid, "message": "PONG"})
        assert events[2] == ("state", {"session": sid, "state": "idle"})

    run(test)


def test_a_stream_that_opens_before_the_start_keeps_the_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})   # the chat is still idle at OpenCode
        events = await finish(fake, provider, sid, chat, [("session.execution.started", {}),
                                                          ("session.text.ended", {"text": "PONG"}),
                                                          ("session.execution.succeeded", {})], 4)
        assert [e[0] for e in events] == ["state", "state", "reply", "state"]
        assert events[2][1]["command_id"] == cid

    run(test)


def test_a_failure_without_the_delivery_names_the_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        busy(fake, chat)
        events = await finish(fake, provider, sid, chat, [("session.execution.failed", {"error": {"message": "x"}})], 3)
        assert events[1][0] == "notice" and events[1][1]["command_id"] == cid
        assert events[1][1]["kind"] == "command_failed"

    run(test)


def test_after_a_restart_the_stream_reads_the_command_from_the_context() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        busy(fake, chat)       # a command of the broker before its restart: this provider does not know it
        session_meta = metadata(fake, chat)["session"]
        assert isinstance(session_meta, dict)
        session_meta["last_command"] = cid       # the broker stored the ID of the command before its restart
        fake.context[chat] = [{"id": message_id(cid), "type": "user", "text": "hello"}]
        events = await finish(fake, provider, sid, chat, [("session.text.ended", {"text": "PONG"}),
                                                          ("session.execution.succeeded", {})], 3)
        assert events[1] == ("reply", {"session": sid, "command_id": cid, "message": "PONG"})

    run(test)


def test_a_missed_text_comes_from_the_context() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        busy(fake, chat)
        fake.context[chat] = [{"id": message_id(cid), "type": "user", "text": "hello"},
                              {"id": "msg_a", "type": "assistant", "content": [{"type": "text", "text": "Late"}]}]
        events = await finish(fake, provider, sid, chat, [("session.execution.succeeded", {})], 3)
        assert events[1] == ("reply", {"session": sid, "command_id": cid, "message": "Late"})

    run(test)


def test_a_failed_prompt_leaves_no_running_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        with pytest.raises(AgentUnavailableError):
            await provider.send_command(sid, {"id": str(uuid.uuid4()), "text": "fail"})
        busy(fake, chat)
        events = await finish(fake, provider, sid, chat, [("session.execution.succeeded", {})], 2)
        assert [e[0] for e in events] == ["state", "state"]     # no command of the broker: no reply

    run(test)


def test_retries_give_retry_status_and_no_thinking_until_output() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        error: JsonObject = {"type": "provider.transport", "message": "Timed out waiting for response headers"}
        at = 1795818090139
        events = await finish(fake, provider, sid, chat, [
            ("session.execution.started", {}),
            ("session.step.started", {}),                                             # the first try
            ("session.retry.scheduled", {"attempt": 2, "at": at, "error": error}),
            ("session.step.started", {}),                                             # the second try: no output
            ("session.retry.scheduled", {"attempt": 3, "at": at + 60000, "error": error}),
            ("session.step.started", {}),
            ("session.text.started", {}),                                             # the model answers
            ("session.text.ended", {"text": "PONG"}),
            ("session.execution.succeeded", {})], 8)
        assert [e[0] for e in events] == ["state", "state", "status", "status", "status", "status", "reply", "state"]
        assert events[2][1]["text"] == "thinking"
        assert events[3][1] == {"session": sid, "kind": "retry", "text": "Timed out waiting for response headers",
                                "attempt": 2, "retry_at": "2026-11-27T22:21:30.139Z"}
        assert (events[4][1]["kind"], events[4][1]["attempt"]) == ("retry", 3)
        assert events[5][1] == {"session": sid, "kind": "activity", "text": "thinking", "language": "en"}
        assert events[6][1]["message"] == "PONG"

    run(test)


def test_a_retry_event_without_a_time_is_not_passed() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        await provider.send_command(sid, {"id": str(uuid.uuid4()), "text": "hello"})
        events = await finish(fake, provider, sid, chat, [("session.retry.scheduled", {"attempt": 2}),
                                                          ("session.execution.failed", {"error": {"message": "x"}})], 3)
        assert [e[0] for e in events] == ["state", "notice", "state"]

    run(test)


def test_a_model_that_opencode_lists_late_is_accepted() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        fake.partial_model_lists = 3          # the first lists after a start have no cloudflare models
        await provider.create_session(request("cloudflare/@cf/openai/gpt-oss-20b"))
        assert len(fake.sessions) == 1 and fake.partial_model_lists == 0

    run(test)


def test_an_empty_model_list_is_asked_again() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        fake.empty_model_lists = 3          # the first lists of a location that OpenCode starts again are empty
        models = await provider.list_models()
        assert models["default"] == "cloudflare/@cf/openai/gpt-oss-20b" and fake.empty_model_lists == 0
        fake.empty_model_lists = 10_000     # OpenCode has no model: 503 after the wait
        with pytest.raises(AgentUnavailableError):
            await provider.list_models()

    run(test)


SYNTHETIC = "msg_2078b330f001jq84ORwcQ5w3Vw"      # an inbox item of OpenCode, e.g. the result of a background task


def assistant(text: str, finish: str = "stop", done: int | None = None) -> JsonObject:
    completed = int(time.time() * 1000) if done is None else done
    return {"id": f"msg_{text}", "type": "assistant", "finish": finish, "time": {"completed": completed},
            "content": [{"type": "text", "text": text}]}


def test_last_turn_of_the_context() -> None:
    cid = str(uuid.uuid4())
    user: JsonObject = {"id": message_id(cid), "type": "user", "text": "hi"}
    synthetic: JsonObject = {"id": SYNTHETIC, "type": "synthetic", "text": "<shell state=completed>"}
    assert last_turn([user, assistant("Later.")])[:2] == (cid, "Later.")
    # A synthetic item after the end of the turn starts a turn of its own.
    assert last_turn([user, assistant("Later."), synthetic, assistant("Joke")])[:2] == (None, "Joke")
    # A synthetic item while the turn runs goes into the turn of the command.
    assert last_turn([user, assistant("", "tool-calls"), synthetic, assistant("Joke")])[:2] == (cid, "Joke")
    # A user message of another tool: no command.
    assert last_turn([{"id": SYNTHETIC, "type": "user"}, assistant("Hi")])[:2] == (None, "Hi")
    assert last_turn([user])[2] is None


def test_a_turn_without_a_command_gives_a_background_result_once() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        events = await finish(fake, provider, sid, chat, [
            ("session.inbox.delivered", {"inboxID": SYNTHETIC}),
            ("session.execution.started", {}),
            ("session.text.ended", {"text": "Here is the joke."}),
            ("session.execution.succeeded", {})], 4)
        assert [e[0] for e in events] == ["state", "state", "notice", "state"]
        assert events[2][1] == {"session": sid, "kind": "background_result", "command_id": None,
                                "text": "Here is the joke."}
        # A new stream does not get it again: a stream got it.
        earlier = int(time.time() * 1000) - 1000         # the end of the turn, before the stream got the result
        fake.context[chat] = [{"id": SYNTHETIC, "type": "synthetic", "text": "x"}, assistant("Here is the joke.", done=earlier)]
        stream = await provider.open_session_stream(sid)
        first: list[Event] = []
        await take(first, stream.events(), 1)
        fake.emit("session.execution.started", {"sessionID": chat})
        await take(first, stream.events(), 2)
        await stream.close()
        assert [e[0] for e in first] == ["state", "state"]

    run(test)


def test_a_new_stream_gives_a_background_result_that_no_stream_got() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        fake.context[chat] = [{"id": message_id(cid), "type": "user", "text": "hi"}, assistant("Later."),
                              {"id": SYNTHETIC, "type": "synthetic", "text": "x"}, assistant("Joke")]
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 2)
        await stream.close()
        assert events[1] == ("notice", {"session": sid, "kind": "background_result", "command_id": None,
                                        "text": "Joke"})

    run(test)


def test_a_synthetic_item_while_a_command_runs_gives_the_reply_of_the_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        events = await finish(fake, provider, sid, chat, [
            ("session.inbox.delivered", {"inboxID": message_id(cid)}),
            ("session.execution.started", {}),
            ("session.inbox.delivered", {"inboxID": SYNTHETIC}),
            ("session.text.ended", {"text": "Both done."}),
            ("session.execution.succeeded", {})], 4)
        assert events[2] == ("reply", {"session": sid, "command_id": cid, "message": "Both done."})

    run(test)


def test_a_turn_without_a_command_and_without_text_gives_no_notice() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        events = await finish(fake, provider, sid, chat, [
            ("session.inbox.delivered", {"inboxID": SYNTHETIC}),
            ("session.execution.started", {}),
            ("session.execution.succeeded", {})], 3)
        assert [e[0] for e in events] == ["state", "state", "state"]

    run(test)


# --- Sessions and chats -------------------------------------------------------------------------

def test_chats_of_a_user_are_the_sessions_of_opencode_in_the_folder_of_the_user() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        free = fake.add_chat(directory=f"{ROOT}/{USER}/notes")                 # another tool, no metadata
        fake.add_chat(directory=f"{ROOT}/notes")                               # the root level: no user
        fake.add_chat(directory=f"{ROOT}/{USER}")                              # the user root: not a workspace
        fake.add_chat(directory=f"{ROOT}/{USER}/a/b")                          # nested
        fake.add_chat(directory=f"{ROOT}/other_user/notes")                    # another user
        fake.add_chat(directory="/elsewhere/x/y", metadata={"session": "not an object"})
        chats = {str(c["id"]): c for c in await provider.list_chats(USER)}
        assert set(chats) == {chat, free}
        assert chats[chat]["session"] == sid and chats[free]["session"] is None
        assert (chats[free]["user_id"], chats[free]["workspace"], chats[free]["workspace_path"]) == (
            USER, "notes", f"{ROOT}/{USER}/notes")
        assert [c["workspace"] for c in await provider.list_chats("other_user")] == ["notes"]
        assert await provider.list_chats("nobody") == []
        assert [s["id"] for s in await provider.list_sessions()] == [sid]

    run(test)


def test_the_index_of_the_sessions_comes_again_from_opencode_after_a_restart() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        restarted = provider_for(fake=fake)
        try:
            session = await restarted.get_session(sid)
            assert chat_of(session) == chat and session["client"] == "example"
            free = fake.add_chat(directory=f"{ROOT}/{USER}/notes")
            other, _ = await created(restarted)
            with pytest.raises(AgentError) as info:      # the index knows that the chat is the chat of sid
                await restarted.select_chat(other, {"chat": chat})
            assert info.value.status == 409 and info.value.body["error"] == "chat_in_use"
            assert chat_of(await restarted.select_chat(other, {"chat": free})) == free
            with pytest.raises(AgentError) as info:
                await restarted.get_session("bs_unknown")
            assert info.value.status == 404
        finally:
            await restarted.close()

    run(test)


def test_a_new_chat_moves_the_session_data_and_the_stream() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, first = await created(provider, instructions="Speak short.")
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 1)
        changed = await provider.select_chat(sid, new_chat(workspace="other_project"))
        second = chat_of(changed)
        assert changed["id"] == sid and second != first
        assert chat_field(changed, "workspace") == "other_project" and chat_field(changed, "session") == sid
        await take(events, stream.events(), 2)
        assert events[1] == ("chat", {"session": sid, "chat": changed["chat"]})
        assert metadata(fake, first).get("session") is None
        data = metadata(fake, second)["session"]
        assert isinstance(data, dict)
        assert data["id"] == sid and data["instructions"] == "Speak short." and data["instructions_sent"] is False
        cid = str(uuid.uuid4())
        fake.emit("session.execution.started", {"sessionID": first})           # the old chat: no event
        fake.emit("session.inbox.delivered", {"sessionID": second, "inboxID": message_id(cid)})
        fake.emit("session.execution.started", {"sessionID": second})
        fake.emit("session.text.ended", {"sessionID": second, "text": "PONG"})
        fake.emit("session.execution.succeeded", {"sessionID": second})
        await take(events, stream.events(), 5)
        await stream.close()
        assert events[2:] == [("state", {"session": sid, "state": "working"}),
                              ("reply", {"session": sid, "command_id": cid, "message": "PONG"}),
                              ("state", {"session": sid, "state": "idle"})]
        chats = {str(c["id"]): c["session"] for c in await provider.list_chats(USER)}
        assert chats == {first: None, second: sid}
        back = await provider.select_chat(sid, {"chat": first})
        assert chat_of(back) == first
        assert await provider.select_chat(sid, {"chat": first}) == back     # the current chat: no change

    run(test)


def test_an_existing_chat_gets_the_tool_policy_of_the_session_or_is_refused() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        policy: JsonObject = {"allow": ["webfetch"], "deny": []}
        sid, first = await created(provider, tools=policy)
        free = fake.add_chat(directory=f"{ROOT}/{USER}/notes")
        changed = await provider.select_chat(sid, {"chat": free})
        assert chat_of(changed) == free and changed["tools"] == policy
        assert fake.sessions[free]["permissions"] == permission_rules(policy)
        assert ("PATCH", f"/api/session/{free}", {"permissions": permission_rules(policy)}) in fake.requests
        fake.patch_permissions = False                 # an OpenCode that keeps the rules of a chat
        other = fake.add_chat(directory=f"{ROOT}/{USER}/notes")
        with pytest.raises(AgentError) as info:
            await provider.select_chat(sid, {"chat": other})
        assert info.value.status == 400 and info.value.body["error"] == "unsupported_tools"
        assert chat_of(await provider.get_session(sid)) == free
        assert "session" not in metadata(fake, other)
        same = fake.add_chat(directory=f"{ROOT}/{USER}/notes", permissions=permission_rules(policy))
        assert chat_of(await provider.select_chat(sid, {"chat": same})) == same     # the same rules: no change
        with pytest.raises(AgentError) as info:
            await provider.create_session(
                {"client": "example", "user_id": USER, "chat": other, "tools": {"allow": None, "deny": ["shell"]}})
        assert info.value.body["error"] == "unsupported_tools"

    run(test)


def test_chat_in_use_busy_and_a_chat_of_another_user() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        owner, taken = await created(provider)
        sid, current = await created(provider)
        for call in (provider.select_chat(sid, {"chat": taken}),
                     provider.create_session({"client": "example", "user_id": USER, "chat": taken}),
                     provider.delete_chat(taken)):
            with pytest.raises(AgentError) as info:
                await call
            assert info.value.status == 409 and info.value.body["error"] == "chat_in_use"
        foreign = fake.add_chat(directory=f"{ROOT}/other_user/notes")
        outside = fake.add_chat(directory=f"{ROOT}/notes")
        for chat in (foreign, outside, "ses_missing"):
            for call in (provider.select_chat(sid, {"chat": chat}),
                         provider.create_session({"client": "example", "user_id": USER, "chat": chat})):
                with pytest.raises(AgentError) as info:
                    await call
                assert info.value.status == 404 and info.value.body["error"] == "not_found"
        busy(fake, current)
        with pytest.raises(AgentError) as info:
            await provider.select_chat(sid, new_chat())
        assert info.value.status == 409 and info.value.body["error"] == "busy"
        with pytest.raises(AgentError) as info:
            await provider.select_chat("bs_unknown", new_chat())
        assert info.value.status == 404
        assert chat_of(await provider.get_session(sid)) == current

    run(test)


def test_delete_of_a_session_keeps_the_chat_and_ends_the_stream() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 1)
        await provider.delete_session(sid)
        rest = [event async for event in stream.events()]
        await stream.close()
        assert rest == []
        assert chat in fake.sessions and metadata(fake, chat).get("session") is None
        assert [(c["id"], c["session"]) for c in await provider.list_chats(USER)] == [(chat, None)]
        assert await provider.list_sessions() == []
        with pytest.raises(AgentError) as info:
            await provider.get_session(sid)
        assert info.value.status == 404
        await provider.delete_chat(chat)
        assert chat not in fake.sessions
        with pytest.raises(AgentError) as info:
            await provider.delete_chat(chat)
        assert info.value.status == 404

    run(test)


def test_the_duplicate_check_and_the_replay_stay_with_the_session() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, first = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        second = chat_of(await provider.select_chat(sid, new_chat()))
        assert await provider.send_command(sid, {"id": cid, "text": "hello"}) == {"id": cid, "status": "duplicate"}
        assert second not in fake.prompts
        # A recent reply in a chat from before the chat became the current chat is not given again.
        free = fake.add_chat(directory=f"{ROOT}/{USER}/notes")
        other = str(uuid.uuid4())
        fake.context[free] = [{"id": message_id(other), "type": "user", "text": "hi"},
                              assistant("Old", done=int(time.time() * 1000) - 100)]
        await provider.select_chat(sid, {"chat": free})
        stream: UpstreamStream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 1)
        fake.emit("session.execution.started", {"sessionID": free})
        await take(events, stream.events(), 2)
        await stream.close()
        assert [e[0] for e in events] == ["state", "state"]

    run(test)


# --- Review findings: races, failed writes and the scope of a chat ----------------------------

def test_a_list_that_overlaps_a_change_does_not_replace_the_index() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        s1, first = await created(provider)
        hold = asyncio.Event()
        fake.hold_list = hold
        listing = asyncio.create_task(provider.list_chats(USER))     # its snapshot: s1 has the first chat
        await asyncio.sleep(0.2)
        fake.hold_list = None
        second = chat_of(await provider.select_chat(s1, new_chat()))
        hold.set()
        await listing                                                 # the old snapshot must not come back
        s2, _ = await created(provider)
        with pytest.raises(AgentError) as info:
            await provider.select_chat(s2, {"chat": second})
        assert info.value.status == 409 and info.value.body["error"] == "chat_in_use"
        with pytest.raises(AgentError) as info:
            await provider.delete_chat(second)
        assert info.value.body["error"] == "chat_in_use"
        assert chat_of(await provider.get_session(s1)) == second
        assert {str(c["id"]): c["session"] for c in await provider.list_chats(USER)}[second] == s1
        assert first in fake.sessions

    run(test)


def test_a_failed_release_of_the_old_chat_finishes_the_change() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, first = await created(provider)
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 1)
        fake.fail_metadata = {first}                  # the old chat keeps the session data
        changed = await provider.select_chat(sid, new_chat())
        second = chat_of(changed)
        await take(events, stream.events(), 2)
        assert events[1] == ("chat", {"session": sid, "chat": changed["chat"]})
        assert chat_of(await provider.get_session(sid)) == second
        chats = {str(c["id"]): c["session"] for c in await provider.list_chats(USER)}
        assert chats == {first: None, second: sid}
        fake.fail_metadata = set()
        await provider.delete_session(sid)            # releases each chat with the session data
        await stream.close()
        assert metadata(fake, first).get("session") is None and metadata(fake, second).get("session") is None
        assert await provider.list_sessions() == []
        with pytest.raises(AgentError) as info:
            await provider.get_session(sid)
        assert info.value.status == 404
        await provider.delete_chat(first)
        assert first not in fake.sessions

    run(test)


def test_the_old_chat_with_session_data_is_released_at_the_next_change() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, first = await created(provider)
        fake.fail_metadata = {first}
        await provider.select_chat(sid, new_chat())
        fake.fail_metadata = set()
        await created(provider)                       # the next locked change
        assert metadata(fake, first).get("session") is None

    run(test)


def test_release_works_when_opencode_merges_the_metadata() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        fake.merge_metadata = True
        sid, first = await created(provider)
        second = chat_of(await provider.select_chat(sid, new_chat()))
        assert {str(c["id"]): c["session"] for c in await provider.list_chats(USER)} == {first: None, second: sid}
        await provider.delete_session(sid)
        restarted = provider_for(fake=fake)
        try:
            assert await restarted.list_sessions() == []
            assert all(c["session"] is None for c in await restarted.list_chats(USER))
        finally:
            await restarted.close()

    run(test)


def test_a_change_of_the_chat_during_the_start_of_a_stream_moves_the_stream() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, first = await created(provider)
        fake.hold_events = asyncio.Event()
        opening = asyncio.create_task(provider.open_session_stream(sid))   # it read the first chat
        await asyncio.sleep(0.2)
        changed = await provider.select_chat(sid, new_chat())
        fake.hold_events.set()
        stream = await opening
        events: list[Event] = []
        await take(events, stream.events(), 2)
        assert events[1] == ("chat", {"session": sid, "chat": changed["chat"]})
        fake.emit("session.execution.started", {"sessionID": chat_of(changed)})
        await take(events, stream.events(), 3)
        await stream.close()
        assert events[2] == ("state", {"session": sid, "state": "working"})

    run(test)


def test_a_running_command_does_not_go_to_the_next_session() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        s1, chat = await created(provider)
        await provider.send_command(s1, {"id": str(uuid.uuid4()), "text": "hello"})    # no stream sees its end
        await provider.select_chat(s1, new_chat())
        s2 = str((await provider.create_session({"client": "example", "user_id": USER, "chat": chat}))["id"])
        events = await finish(fake, provider, s2, chat, [("session.execution.started", {}),
                                                         ("session.text.ended", {"text": "Background."}),
                                                         ("session.execution.succeeded", {})], 4)
        assert events[2] == ("notice", {"session": s2, "kind": "background_result", "command_id": None,
                                        "text": "Background."})
        # A working chat with a command of another session in its context: no command for this session.
        other = str(uuid.uuid4())
        busy(fake, chat)
        fake.context[chat] = [{"id": message_id(other), "type": "user", "text": "x"}]
        events = await finish(fake, provider, s2, chat, [("session.execution.succeeded", {})], 2)
        assert [e[0] for e in events] == ["state", "state"]

    run(test)


def test_a_failed_write_after_the_prompt_keeps_the_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider, instructions="Speak short.")
        cid = str(uuid.uuid4())
        fake.fail_metadata = {chat}
        assert await provider.send_command(sid, {"id": cid, "text": "hello"}) == {"id": cid, "status": "accepted"}
        fake.fail_metadata = set()
        await provider.select_chat(sid, new_chat())
        assert await provider.send_command(sid, {"id": cid, "text": "hello"}) == {"id": cid, "status": "duplicate"}
        assert len(fake.prompts[chat]) == 1

    run(test)


def test_too_many_pages_of_the_list_is_an_error() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        await created(provider)
        fake.endless_pages = True
        with pytest.raises(AgentUnavailableError, match="pages"):
            await provider.list_chats(USER)

    run(test)


def test_a_change_to_a_working_chat_gives_its_state_after_the_chat_event() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, _ = await created(provider)
        free = fake.add_chat(directory=f"{ROOT}/{USER}/notes")
        busy(fake, free)                               # a background turn runs in the chat
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 1)
        changed = await provider.select_chat(sid, {"chat": free})
        await take(events, stream.events(), 3)
        await stream.close()
        assert events[1:] == [("chat", {"session": sid, "chat": changed["chat"]}),
                              ("state", {"session": sid, "state": "working"})]

    run(test)


def test_a_chat_that_breaks_the_schema_is_not_listed() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        odd = fake.add_chat(directory=f"{ROOT}/{USER}/notes")
        fake.sessions[""] = {**fake.sessions.pop(odd), "id": ""}      # an empty ID breaks Chat
        assert [c["id"] for c in await provider.list_chats(USER)] == [chat]
        assert [s["id"] for s in await provider.list_sessions()] == [sid]

    run(test)


def test_only_a_chat_in_the_folder_of_a_user_can_be_deleted_or_selected() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        outside = fake.add_chat(directory="/elsewhere/project")
        legacy = fake.add_chat(directory=f"{ROOT}/project")
        child = fake.add_chat(directory=f"{ROOT}/{USER}/example_project", parent=chat)
        for target in (outside, legacy, child):
            with pytest.raises(AgentError) as info:
                await provider.delete_chat(target)
            assert info.value.status == 404, target
            with pytest.raises(AgentError) as info:
                await provider.select_chat(sid, {"chat": target})
            assert info.value.status == 404, target
            assert target in fake.sessions

    run(test)


def test_a_workspace_name_is_not_trimmed() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        for name in ("x\n", "x/", "x/..", "../other_user/x", "a/../b"):
            with pytest.raises(AgentError) as info:
                await provider.create_session(request(workspace=name))
            assert info.value.status == 400, name
        session = await provider.create_session(request(workspace="./x"))
        assert chat_field(session, "workspace") == "x"
        assert str(chat_field(session, "workspace_path")).endswith(f"/{USER}/x")

    run(test)


def test_the_delete_of_a_working_session_stops_the_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        fake.busy_on_prompt = True              # the turn runs until the interrupt
        sid, chat = await created(provider)
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        stream = await provider.open_session_stream(sid)
        events = [event async for event in _until_end(provider, sid, stream)]
        await stream.close()
        assert events == [("state", {"session": sid, "state": "working"}),
                          ("notice", {"session": sid, "kind": "command_dropped", "command_id": cid,
                                      "text": "interrupted: the session is deleted", "language": "en"}),
                          ("state", {"session": sid, "state": "idle"})]
        assert ("POST", f"/api/session/{chat}/interrupt", None) in fake.requests
        assert chat in fake.sessions and metadata(fake, chat).get("session") is None
        free = await provider.create_session({"client": "example", "user_id": USER, "chat": chat})
        assert free["state"] == "idle"

    run(test)


async def _until_end(provider: OpencodeProvider, sid: str, stream: UpstreamStream) -> AsyncIterator[Event]:
    """The events of the stream; the deletion of the session starts after the first event."""
    deleting: asyncio.Task[None] | None = None
    async for event in stream.events():
        yield event
        if deleting is None:
            deleting = asyncio.create_task(provider.delete_session(sid))
    if deleting is not None:
        await deleting


def test_a_working_session_whose_turn_does_not_end_is_not_deleted() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        busy(fake, chat)                        # the fake OpenCode does not end the turn at the interrupt
        with pytest.raises(AgentUnavailableError, match="did not end"):
            await provider.delete_session(sid)
        assert chat_of(await provider.get_session(sid)) == chat
        assert metadata(fake, chat).get("session") is not None

    run(test)


# --- Second review: a list inside one change, deleted sessions, cancelled requests --------------

def test_a_list_inside_one_change_does_not_replace_the_index() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        s1, first = await created(provider)
        create, listed, patch = asyncio.Event(), asyncio.Event(), asyncio.Event()
        fake.hold_create = create
        selecting = asyncio.create_task(provider.select_chat(s1, new_chat()))    # waits before the new chat
        await asyncio.sleep(0.2)
        fake.hold_list = listed
        listing = asyncio.create_task(provider.list_chats(USER))     # its snapshot: s1 has the first chat
        await asyncio.sleep(0.2)
        fake.hold_list, fake.hold_patch = None, patch
        create.set()                                 # the new chat and the index; then the release waits
        await asyncio.sleep(0.2)
        listed.set()                                 # the list ends inside the change
        await listing
        patch.set()
        fake.hold_create = fake.hold_patch = None
        second = chat_of(await selecting)
        s2, _ = await created(provider)
        with pytest.raises(AgentError) as info:
            await provider.select_chat(s2, {"chat": second})
        assert info.value.status == 409 and info.value.body["error"] == "chat_in_use"
        assert chat_of(await provider.get_session(s1)) == second
        assert first in fake.sessions

    run(test)


def test_a_deleted_session_does_not_come_back_from_a_chat_with_old_data() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, first = await created(provider)
        fake.fail_metadata = {first}
        await provider.select_chat(sid, new_chat())     # the first chat keeps old data of the session
        await provider.delete_session(sid)              # the write to the first chat fails again
        assert metadata(fake, first).get("session") is not None
        assert await provider.list_sessions() == []
        assert all(c["session"] is None for c in await provider.list_chats(USER))
        with pytest.raises(AgentError) as info:
            await provider.get_session(sid)
        assert info.value.status == 404
        fake.fail_metadata = set()
        await created(provider)                          # the next change removes the old data
        assert metadata(fake, first).get("session") is None
        await provider.list_chats(USER)
        assert sid not in provider._deleted             # no chat carries the ID: the set does not grow

    run(test)


def test_a_cancelled_change_of_the_chat_ends_with_the_stream_on_the_new_chat() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, _ = await created(provider)
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 1)
        patch = asyncio.Event()
        fake.hold_patch = patch                          # the release of the old chat waits
        selecting = asyncio.create_task(provider.select_chat(sid, new_chat()))
        await asyncio.sleep(0.2)
        selecting.cancel()                               # the client went away
        with pytest.raises(asyncio.CancelledError):
            await selecting
        patch.set()
        fake.hold_patch = None
        await take(events, stream.events(), 2)
        await stream.close()
        current = chat_of(await provider.get_session(sid))
        name, body = events[1]
        chat = body.get("chat")
        assert name == "chat" and isinstance(chat, dict) and chat.get("id") == current

    run(test)


def test_a_cancelled_delete_of_a_session_ends_its_stream() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, chat = await created(provider)
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        await take(events, stream.events(), 1)
        patch = asyncio.Event()
        fake.hold_patch = patch
        deleting = asyncio.create_task(provider.delete_session(sid))
        await asyncio.sleep(0.2)
        deleting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await deleting
        patch.set()
        fake.hold_patch = None
        rest = [event async for event in stream.events()]
        await stream.close()
        assert rest == [] and metadata(fake, chat).get("session") is None
        with pytest.raises(AgentError):
            await provider.get_session(sid)

    run(test)


def test_a_chat_whose_release_fails_gives_one_warning(caplog: pytest.LogCaptureFixture) -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid, first = await created(provider)
        fake.fail_metadata = {first}
        await provider.select_chat(sid, new_chat())
        for _ in range(3):
            await provider.send_command(sid, {"id": str(uuid.uuid4()), "text": "x"})
            await provider.interrupt(sid)

    with caplog.at_level("WARNING", logger="agent_broker"):
        run(test)
    assert len([r for r in caplog.records if "old session data of the chat" in r.getMessage()]) == 1


def test_workspaces_are_the_folders_of_the_user() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        root = "/home/opencode/workspace/user-7"
        assert await provider.list_workspaces(user_id="user-7") == []
        fake.folders |= {root, f"{root}/b", f"{root}/a a", f"{root}/.hidden", f"{root}/b/deep", f"{root}-x", f"{root}-x/c"}
        fake.files |= {f"{root}/notes.txt"}
        assert await provider.list_workspaces(user_id="user-7") == ["a a", "b"]
        fake.fs_status = 500
        with pytest.raises(AgentUnavailableError):
            await provider.list_workspaces(user_id="user-7")
    run(test)


def test_delete_user_removes_the_chats_and_the_folder_of_only_this_user() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        root = "/home/opencode/workspace/user-7"
        request: JsonObject = {"client": "example", "workspace": "x", "force": True,
                               "model": "cloudflare/@cf/openai/gpt-oss-20b"}
        await provider.create_session({**request, "user_id": "user-7"})
        free = fake.add_chat(directory=f"{root}/y")
        kept = await provider.create_session({**request, "user_id": "user-70"})
        fake.remove_works = False
        with pytest.raises(AgentUnavailableError, match="user-7 is not removed"):
            await provider.delete_user(user_id="user-7")
        assert root in fake.folders and free not in fake.sessions
        fake.remove_works = True
        await provider.delete_user(user_id="user-7")
        assert fake.shell_commands[-1] == {"command": f"rm -rf -- {root}"}
        assert not [path for path in fake.folders if path == root or path.startswith(root + "/")]
        assert f"{root}0/x" in fake.folders
        assert [s["id"] for s in await provider.list_sessions()] == [kept["id"]]
        count = len(fake.shell_commands)
        await provider.delete_user(user_id="user-7")                    # no data: no command
        assert len(fake.shell_commands) == count
    run(test)


@pytest.mark.parametrize(("root", "user_id"), [("/", "home"), ("/w", ".."), ("/w", ""), ("/w", "a/b")])
def test_delete_user_refuses_a_folder_that_is_not_of_a_user(root: str, user_id: str) -> None:
    async def main() -> None:
        fake = FakeOpencode(password="secret")
        await fake.start()
        provider = OpencodeProvider(agent="opencode", url=fake.url, password="secret", request_timeout=2,
                                    workspace_root=root)
        try:
            with pytest.raises(AgentUnavailableError):
                await provider.delete_user(user_id=user_id)
            assert fake.requests == []
        finally:
            await provider.close()
            await fake.stop()
    asyncio.run(main())
