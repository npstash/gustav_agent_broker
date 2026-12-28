"""The deletions of users, chats and sessions: the store in PostgreSQL, the repeat, the restart and the drop."""
from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import signal
from collections.abc import Callable, Coroutine
from pathlib import Path

import pytest
from docker_host import DockerHost
from fake_agent import FakeAgent
from maya_creds import CredentialStore
from postgres_server import PostgresServer
from rig import Rig, engine, run, settings_for, until

import gustav_agent_broker_client as abc_
from gustav_agent_broker_service.app import Broker
from gustav_agent_broker_service.settings import Settings


def stored(database: PostgresServer) -> list[tuple[object, ...]]:
    """The open deletions in the database: agent, kind, target."""
    with database.connect() as connection:
        return connection.execute("SELECT agent, kind, target FROM deletions ORDER BY id").fetchall()


def with_broker(store: CredentialStore, test: Callable[[Rig], Coroutine[object, object, None]], agent: FakeAgent,
                change: Callable[[Settings], Settings] = lambda conf: conf) -> None:
    """Run the test with a broker. The test starts and stops the agent."""
    async def main() -> None:
        host = DockerHost()
        if not agent.port:          # reserve the port: the settings of the broker need it
            await agent.start()
            await agent.stop()
        broker = Broker(change(settings_for(agent)), store, docker=engine(host=host))
        await broker.start()
        try:
            await asyncio.wait_for(test(Rig(broker, agent, host)), 20)
        finally:
            await broker.stop()
            if agent.running:
                await agent.stop()
    asyncio.run(main())


def test_confirmed_deletion_leaves_no_entry(tmp_path: Path, store: CredentialStore, database: PostgresServer) -> None:
    async def test(rig: Rig) -> None:
        rig.agent.add_session(user_id="user-3", workspace="b", state="working")
        rig.agent.add_chat(user_id="user-3", workspace="a")
        kept = rig.agent.add_session()
        async with rig.client() as bc:
            assert await bc.list_workspaces("claude", "user-3") == ["a", "b"]
            assert await bc.delete_user("claude", "user-3") is None
            assert await bc.list_workspaces("claude", "user-3") == [] and await bc.list_chats("claude", "user-3") == []
            assert list(rig.agent.sessions) == [kept]
            assert await bc.delete_user("claude", "user-3") is None         # no data is no error
            assert await bc.list_deletions() == []
    run(test, tmp_path, store)
    assert stored(database) == []


def test_refused_deletion_leaves_no_entry(tmp_path: Path, store: CredentialStore, database: PostgresServer) -> None:
    async def test(rig: Rig) -> None:
        session = rig.agent.add_session()
        chat = str(rig.agent.sessions[session]["chat"])
        async with rig.client() as bc:
            with pytest.raises(abc_.ChatInUseError):
                await bc.delete_chat("claude", chat)
            with pytest.raises(abc_.NotFoundError):
                await bc.delete_session("claude", "no-such-session")
            assert await bc.list_deletions() == []
    run(test, tmp_path, store)
    assert stored(database) == []


def test_deletion_is_repeated_until_the_agent_answers(store: CredentialStore, database: PostgresServer) -> None:
    async def test(rig: Rig) -> None:
        await rig.agent.start()
        session = rig.agent.add_session(user_id="user-3")
        other = rig.agent.add_session()
        await rig.agent.stop()
        async with rig.client() as bc:
            held = await bc.delete_user("claude", "user-3")
            assert held is not None and (held.agent, held.kind, held.target) == (
                "claude", abc_.DeletionKind.USER, "user-3")
            assert held.attempts == 1 and held.last_error is not None and "not reachable" in held.last_error
            assert (await bc.delete_session("claude", other)) is not None
            again = await bc.delete_user("claude", "user-3")
            assert again is not None and again.id == held.id
            assert stored(database) == [("claude", "user", "user-3"), ("claude", "session", other)]
            await rig.agent.start()
            await until(lambda: stored(database) == [])
            assert session not in rig.agent.sessions and other not in rig.agent.sessions
    with_broker(store=store, test=test, agent=FakeAgent())


def test_deletion_continues_after_a_restart_of_the_broker(store: CredentialStore, database: PostgresServer) -> None:
    agent = FakeAgent()
    chats: list[str] = []

    async def before(rig: Rig) -> None:
        await agent.start()
        chats.append(agent.add_chat())
        await agent.stop()
        async with rig.client() as bc:
            assert await bc.delete_chat("claude", chats[0]) is not None

    async def after(rig: Rig) -> None:
        await agent.start()
        await until(lambda: stored(database) == [])
        assert chats[0] not in agent.chats

    # The first broker never tries again: only the restart continues the deletion.
    with_broker(store=store, test=before, agent=agent,
                change=lambda conf: dataclasses.replace(conf, deletion_retry_min=60.0))
    assert stored(database) == [("claude", "chat", chats[0])]
    with_broker(store=store, test=after, agent=agent)


def test_repeat_of_a_done_deletion_ends(store: CredentialStore, database: PostgresServer) -> None:
    """The agent did the deletion, and the broker did not get the answer: 404 confirms the repeat."""
    async def test(rig: Rig) -> None:
        async with rig.client() as bc:
            assert await bc.delete_session("claude", "ses_gone") is not None
            await rig.agent.start()
            await until(lambda: stored(database) == [])
    with_broker(store=store, test=test, agent=FakeAgent())


def test_error_answer_does_not_confirm_the_deletion_of_a_user(tmp_path: Path, store: CredentialStore) -> None:
    """An agent without the operation answers 404. The data of the user stays, so the deletion stays open."""
    async def test(rig: Rig) -> None:
        rig.agent.raw_next = (404, b'{"error": "not_found", "message": "no such path"}')
        async with rig.client() as bc:
            held = await bc.delete_user("claude", "user-1")
            assert held is not None and held.attempts == 1
            await until(lambda: rig.agent.requests.count(("DELETE", "/users/user-1")) >= 2)
    run(test, tmp_path, store)


def test_long_deletion_answers_before_its_end(store: CredentialStore, database: PostgresServer) -> None:
    async def test(rig: Rig) -> None:
        await rig.agent.start()
        rig.agent.hold_delete = asyncio.Event()
        async with rig.client() as bc:
            held = await bc.delete_user("claude", "user-1")
            assert held is not None and held.attempts == 0 and held.last_error is None
            rig.agent.hold_delete.set()
            await until(lambda: stored(database) == [])
            assert rig.agent.requests.count(("DELETE", "/users/user-1")) == 1
    with_broker(store=store, test=test, agent=FakeAgent(),
                change=lambda conf: dataclasses.replace(conf, deletion_answer_wait=0.2))


def test_drop_stops_the_repeat(store: CredentialStore, database: PostgresServer) -> None:
    async def test(rig: Rig) -> None:
        async with rig.client() as bc:
            held = await bc.delete_user("claude", "user-1")
            assert held is not None and [item.id for item in await bc.list_deletions()] == [held.id]
            await bc.drop_deletion(held.id)
            with pytest.raises(abc_.NotFoundError):
                await bc.drop_deletion(held.id)
            assert stored(database) == []
            await rig.agent.start()
            await asyncio.sleep(0.5)
            assert ("user-1", "x") in rig.agent.workspaces
            assert ("DELETE", "/users/user-1") not in rig.agent.requests
    with_broker(store=store, test=test, agent=FakeAgent())


def test_deletion_at_an_agent_that_is_not_served_stays(store: CredentialStore, database: PostgresServer) -> None:
    async def nothing(rig: Rig) -> None:
        pass

    async def test(rig: Rig) -> None:
        async with rig.client() as bc:
            await asyncio.sleep(0.3)
            items = await bc.list_deletions()
            assert [(item.agent, item.target) for item in items] == [("retired", "user-1")]
            assert items[0].attempts >= 1 and items[0].last_error is not None and "retired" in items[0].last_error
    with_broker(store=store, test=nothing, agent=FakeAgent())
    with database.connect() as connection:
        connection.execute("INSERT INTO deletions (agent, kind, target) VALUES ('retired', 'user', 'user-1')")
    with_broker(store=store, test=test, agent=FakeAgent())


def test_database_that_stops_refuses_only_the_deletions(tmp_path: Path, store: CredentialStore,
                                                        database: PostgresServer) -> None:
    async def test(rig: Rig) -> None:
        session = rig.agent.add_session()
        async with rig.client() as bc:
            assert await bc.list_deletions() == []
            await asyncio.to_thread(database.stop)
            try:
                with pytest.raises(abc_.DatabaseUnavailableError):
                    await bc.delete_session("claude", session)
                assert session in rig.agent.sessions
                assert [item.id for item in await bc.list_sessions("claude")] == [session]
            finally:
                await asyncio.to_thread(database.start)
            assert await bc.delete_session("claude", session) is None
    run(test, tmp_path, store)


def test_start_waits_for_the_database(store: CredentialStore, database: PostgresServer) -> None:
    async def main() -> None:
        agent = FakeAgent()
        await agent.start()
        broker = Broker(settings_for(agent), store, docker=engine(host=DockerHost()))
        await asyncio.to_thread(database.stop)
        start = asyncio.create_task(broker.start())
        try:
            await asyncio.sleep(0.3)
            assert not start.done() and broker.port is None
        finally:
            await asyncio.to_thread(database.start)
        await asyncio.wait_for(start, 10)
        assert broker.port is not None
        await broker.stop()
        await agent.stop()
    asyncio.run(main())


def test_wrong_requests(tmp_path: Path, store: CredentialStore) -> None:
    async def test(rig: Rig) -> None:
        for method, path, code in (
                ("DELETE", "/agents/claude/users/Upper", 400), ("DELETE", "/agents/claude/users/%2e%2e", 400),
                ("DELETE", "/agents/none/users/user-1", 404), ("DELETE", "/deletions/x", 404),
                ("DELETE", "/deletions/" + "9" * 40, 404), ("DELETE", "/deletions/7", 404),
                ("GET", "/agents/claude/workspaces", 400), ("GET", "/agents/claude/workspaces?user_id=A", 400)):
            status, text = await rig.raw(method, path)
            assert (status, "error" in json.loads(text)) == (code, True), (method, path, status, text)
        assert not [request for request in rig.agent.requests if request[0] == "DELETE"]
    run(test, tmp_path, store)


def test_signal_ends_a_start_that_waits_for_the_database(store: CredentialStore, database: PostgresServer) -> None:
    async def main() -> int:
        broker = Broker(settings_for(FakeAgent()), store, docker=engine(host=DockerHost()))
        await asyncio.to_thread(database.stop)
        try:
            task = asyncio.create_task(broker.run())
            await asyncio.sleep(0.3)
            assert not task.done()
            os.kill(os.getpid(), signal.SIGTERM)
            return await asyncio.wait_for(task, 5)
        finally:
            await asyncio.to_thread(database.start)
    assert asyncio.run(main()) == 0
