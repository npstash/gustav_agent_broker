"""The provider opencode against a fake OpenCode 2.4.2."""
from __future__ import annotations

import asyncio
import shlex
import time
import uuid
from collections.abc import Callable, Coroutine

import pytest
from fake_opencode import PASSWORD, FakeOpencode

from gustaw_agent_broker_client.jsontypes import JsonObject, JsonValue
from gustaw_agent_broker_service.errors import AgentError, AgentUnavailableError
from gustaw_agent_broker_service.opencode import (OpencodeProvider, command_id, last_turn, message_id, mkdir_command,
                                           permission_rules, shell_ended)
from gustaw_agent_broker_service.provider import Event

type Test = Callable[[FakeOpencode, OpencodeProvider], Coroutine[object, object, None]]


ROOT = "/home/opencode/workspace"


def run(test: Test) -> None:
    async def main() -> None:
        fake = FakeOpencode()
        await fake.start()
        provider = OpencodeProvider("opencode", fake.url, PASSWORD, 5.0, ROOT,
                                    folder_wait=0.5, folder_poll=0.01, model_wait=0.3, model_list_wait=0.3,
                                    model_poll=0.01)
        try:
            await test(fake, provider)
        finally:
            await provider.close()
            await fake.stop()
    asyncio.run(main())


def request(model: str = "cloudflare/@cf/openai/gpt-oss-20b", **extra: JsonValue) -> JsonObject:
    body: JsonObject = {"client": "example", "workspace": "example_project", "force": True, "model": model}
    body.update(extra)
    return body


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
        session = await provider.create_session(request(tools=policy))
        method, path, body = fake.requests[-1]
        assert (method, path) == ("POST", "/api/session") and isinstance(body, dict)
        assert body["location"] == {"directory": "/home/opencode/workspace/example_project"}
        assert body["model"] == {"id": "@cf/openai/gpt-oss-20b", "providerID": "cloudflare"}
        permissions = body["permissions"]
        assert isinstance(permissions, list) and permissions[0] == {"action": "*", "resource": "*", "effect": "deny"}
        assert session["model"] == "cloudflare/@cf/openai/gpt-oss-20b" and session["effort"] == "auto"
        assert session["tools"] == policy and session["client"] == "example" and session["workspace"] == "example_project"
        assert session["agent"] == "opencode" and session["state"] == "idle"
        assert [s["id"] for s in await provider.list_sessions()] == [session["id"]]

    run(test)


def test_a_missing_folder_needs_force() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        with pytest.raises(AgentError) as info:
            await provider.create_session(request(force=False))
        assert info.value.status == 404 and info.value.body["error"] == "workspace_not_found" and not fake.sessions
        assert fake.shell_commands == []                          # without force, no folder is made
        await provider.create_session(request(force=True))
        assert "/home/opencode/workspace/example_project" in fake.folders
        assert fake.shell_commands == [{"command": "mkdir -p -- /home/opencode/workspace/example_project"}]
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
        with pytest.raises(AgentError) as info:
            await provider.create_session(request(workspace="a/b"))
        assert info.value.status == 400
        assert not fake.sessions

    run(test)


def test_settings_change_the_model_and_refuse_a_working_session() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        session = await provider.create_session(request())
        sid = str(session["id"])
        changed = await provider.set_session_settings(sid, {"model": "ollama/qwen3:4b-instruct"})
        assert changed["model"] == "ollama/qwen3:4b-instruct"
        assert fake.requests[-2][1] == f"/api/session/{sid}/model"
        fake.sessions[sid]["time"] = {"created": 1, "busy": 3, "idle": 2}
        with pytest.raises(AgentError) as info:
            await provider.set_session_settings(sid, {"model": "cloudflare/@cf/openai/gpt-oss-20b"})
        assert info.value.status == 409

    run(test)


def test_commands_and_duplicates() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        assert await provider.send_command(sid, {"id": cid, "text": "hello"}) == {"id": cid, "status": "accepted"}
        assert fake.prompts[sid] == [{"id": message_id(cid), "text": "hello"}]
        assert await provider.send_command(sid, {"id": cid, "text": "hello"}) == {"id": cid, "status": "duplicate"}

    run(test)


def test_instructions_go_in_front_of_the_first_command_and_again_after_a_change() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request(instructions="Speak short.")))["id"])
        texts: list[str] = []

        async def send(text: str) -> None:
            await provider.send_command(sid, {"id": str(uuid.uuid4()), "text": text})
            texts.append(str(fake.prompts[sid][-1]["text"]))

        await send("one")
        await send("two")
        await provider.set_session_settings(sid, {"instructions": "Speak short."})     # the same: no change
        await send("three")
        await provider.set_session_settings(sid, {"instructions": "Speak long."})
        await send("four")
        await send("five")
        assert texts == ["Speak short.\n\none", "two", "three", "Speak long.\n\nfour", "five"]
        plain = str((await provider.create_session(request()))["id"])
        await provider.send_command(plain, {"id": str(uuid.uuid4()), "text": "hello"})
        assert fake.prompts[plain][-1]["text"] == "hello"

    run(test)


async def take(events: list[Event], stream_events: object, count: int) -> None:
    iterator = stream_events.__aiter__()  # type: ignore[attr-defined]
    while len(events) < count:
        events.append(await asyncio.wait_for(iterator.__anext__(), 5))


def test_the_session_stream_maps_the_events_of_opencode() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        stream = await provider.open_session_stream(sid)
        events: list[Event] = []
        reader = asyncio.create_task(take(events, stream.events(), 7))
        await asyncio.sleep(0.2)
        other: JsonObject = {"sessionID": "ses_other"}
        fake.emit("session.execution.started", other)                  # another session: no event
        fake.emit("session.inbox.delivered", {"sessionID": sid, "inboxID": message_id(cid)})
        fake.emit("session.execution.started", {"sessionID": sid})
        fake.emit("session.tool.called", {"sessionID": sid, "id": "t1"})
        fake.emit("session.text.ended", {"sessionID": sid, "text": "PONG"})
        fake.emit("session.execution.succeeded", {"sessionID": sid})
        second = str(uuid.uuid4())
        fake.emit("session.inbox.delivered", {"sessionID": sid, "inboxID": message_id(second)})
        fake.emit("session.execution.failed", {"sessionID": sid, "error": {"message": "rate limit"}})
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
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        now = int(time.time() * 1000)
        fake.context[sid] = [{"id": message_id(cid), "type": "user", "text": "hi"},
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
        path = f"{ROOT}/{name}"
        assert path in fake.folders and session["workspace_path"] == path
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


def busy(fake: FakeOpencode, sid: str) -> None:
    """Mark the fake session as working: busy after the last idle."""
    times = fake.sessions[sid]["time"]
    assert isinstance(times, dict)
    times["busy"] = int(time.time() * 1000)


async def finish(fake: FakeOpencode, provider: OpencodeProvider, sid: str, emitted: list[tuple[str, JsonObject]],
                 count: int) -> list[Event]:
    """Open a session stream, emit the events of OpenCode, and give ``count`` events of the stream."""
    stream = await provider.open_session_stream(sid)
    events: list[Event] = []
    reader = asyncio.create_task(take(events, stream.events(), count))
    await asyncio.sleep(0.2)
    for kind, data in emitted:
        fake.emit(kind, {"sessionID": sid, **data})
    await asyncio.wait_for(reader, 5)
    await stream.close()
    return events


def test_a_stream_that_opens_after_the_delivery_gives_the_reply() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        busy(fake, sid)       # OpenCode delivered the command before the stream opened: no inbox.delivered
        events = await finish(fake, provider, sid, [("session.text.ended", {"text": "PONG"}),
                                                    ("session.execution.succeeded", {})], 3)
        assert events[0] == ("state", {"session": sid, "state": "working"})
        assert events[1] == ("reply", {"session": sid, "command_id": cid, "message": "PONG"})
        assert events[2] == ("state", {"session": sid, "state": "idle"})

    run(test)


def test_a_stream_that_opens_before_the_start_keeps_the_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})   # the session is still idle at OpenCode
        events = await finish(fake, provider, sid, [("session.execution.started", {}),
                                                    ("session.text.ended", {"text": "PONG"}),
                                                    ("session.execution.succeeded", {})], 4)
        assert [e[0] for e in events] == ["state", "state", "reply", "state"]
        assert events[2][1]["command_id"] == cid

    run(test)


def test_a_failure_without_the_delivery_names_the_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        busy(fake, sid)
        events = await finish(fake, provider, sid, [("session.execution.failed", {"error": {"message": "x"}})], 3)
        assert events[1][0] == "notice" and events[1][1]["command_id"] == cid
        assert events[1][1]["kind"] == "command_failed"

    run(test)


def test_after_a_restart_the_stream_reads_the_command_from_the_context() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        busy(fake, sid)       # a command of the broker before its restart: this provider does not know it
        fake.context[sid] = [{"id": message_id(cid), "type": "user", "text": "hello"}]
        events = await finish(fake, provider, sid, [("session.text.ended", {"text": "PONG"}),
                                                    ("session.execution.succeeded", {})], 3)
        assert events[1] == ("reply", {"session": sid, "command_id": cid, "message": "PONG"})

    run(test)


def test_a_missed_text_comes_from_the_context() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        busy(fake, sid)
        fake.context[sid] = [{"id": message_id(cid), "type": "user", "text": "hello"},
                             {"id": "msg_a", "type": "assistant", "content": [{"type": "text", "text": "Late"}]}]
        events = await finish(fake, provider, sid, [("session.execution.succeeded", {})], 3)
        assert events[1] == ("reply", {"session": sid, "command_id": cid, "message": "Late"})

    run(test)


def test_a_failed_prompt_leaves_no_running_command() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        with pytest.raises(AgentUnavailableError):
            await provider.send_command(sid, {"id": str(uuid.uuid4()), "text": "fail"})
        busy(fake, sid)
        events = await finish(fake, provider, sid, [("session.execution.succeeded", {})], 2)
        assert [e[0] for e in events] == ["state", "state"]     # no command of the broker: no reply

    run(test)


def test_retries_give_retry_status_and_no_thinking_until_output() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        error: JsonObject = {"type": "provider.transport", "message": "Timed out waiting for response headers"}
        at = 1795818090139
        events = await finish(fake, provider, sid, [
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
        sid = str((await provider.create_session(request()))["id"])
        await provider.send_command(sid, {"id": str(uuid.uuid4()), "text": "hello"})
        events = await finish(fake, provider, sid, [("session.retry.scheduled", {"attempt": 2}),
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
        sid = str((await provider.create_session(request()))["id"])
        events = await finish(fake, provider, sid, [
            ("session.inbox.delivered", {"inboxID": SYNTHETIC}),
            ("session.execution.started", {}),
            ("session.text.ended", {"text": "Here is the joke."}),
            ("session.execution.succeeded", {})], 4)
        assert [e[0] for e in events] == ["state", "state", "notice", "state"]
        assert events[2][1] == {"session": sid, "kind": "background_result", "command_id": None,
                                "text": "Here is the joke."}
        # A new stream does not get it again: a stream got it.
        earlier = int(time.time() * 1000) - 1000         # the end of the turn, before the stream got the result
        fake.context[sid] = [{"id": SYNTHETIC, "type": "synthetic", "text": "x"}, assistant("Here is the joke.", done=earlier)]
        stream = await provider.open_session_stream(sid)
        first: list[Event] = []
        await take(first, stream.events(), 1)
        fake.emit("session.execution.started", {"sessionID": sid})
        await take(first, stream.events(), 2)
        await stream.close()
        assert [e[0] for e in first] == ["state", "state"]

    run(test)


def test_a_new_stream_gives_a_background_result_that_no_stream_got() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        fake.context[sid] = [{"id": message_id(cid), "type": "user", "text": "hi"}, assistant("Later."),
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
        sid = str((await provider.create_session(request()))["id"])
        cid = str(uuid.uuid4())
        await provider.send_command(sid, {"id": cid, "text": "hello"})
        events = await finish(fake, provider, sid, [
            ("session.inbox.delivered", {"inboxID": message_id(cid)}),
            ("session.execution.started", {}),
            ("session.inbox.delivered", {"inboxID": SYNTHETIC}),
            ("session.text.ended", {"text": "Both done."}),
            ("session.execution.succeeded", {})], 4)
        assert events[2] == ("reply", {"session": sid, "command_id": cid, "message": "Both done."})

    run(test)


def test_a_turn_without_a_command_and_without_text_gives_no_notice() -> None:
    async def test(fake: FakeOpencode, provider: OpencodeProvider) -> None:
        sid = str((await provider.create_session(request()))["id"])
        events = await finish(fake, provider, sid, [
            ("session.inbox.delivered", {"inboxID": SYNTHETIC}),
            ("session.execution.started", {}),
            ("session.execution.succeeded", {})], 3)
        assert [e[0] for e in events] == ["state", "state", "state"]

    run(test)
