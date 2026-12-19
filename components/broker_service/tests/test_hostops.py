"""The container control through hostops: the engine against the fake hostops client, and the broker with it."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Coroutine
from pathlib import Path
from unittest.mock import create_autospec

import pytest
from docker_host import DockerHost, docker_event
from fake_agent import FakeAgent
from gustav_hostops_client import AsyncEventStream, AsyncHostOps, DockerObject, HostOpsError, NotGrantedError
from maya_auth import CredentialStore
from rig import CONTAINER, engine, make_tls, pending_tasks, settings_for, until

import gustav_agent_broker_client as abc_
from gustav_agent_broker_client.models import ContainerState
from gustav_agent_broker_service.app import Broker
from gustav_agent_broker_service.docker import ContainerEvent
from gustav_agent_broker_service.errors import ContainerMissingError, DockerUnavailableError
from gustav_agent_broker_service.hostops import HostopsEngine, HostopsError
from gustav_agent_broker_service.tls import server_context

NOT_GRANTED = -32001
FAILED = -32002
type Test = Callable[[DockerHost, HostopsEngine], Coroutine[object, object, None]]


def run(test: Test) -> None:
    async def main() -> None:
        host = DockerHost()
        await asyncio.wait_for(test(host, engine(host=host)), 10)
        assert not await pending_tasks()
    asyncio.run(main())


def test_inspect_lists_the_containers_and_takes_the_exact_name() -> None:
    async def test(host: DockerHost, docker: HostopsEngine) -> None:
        host.states["gustav_claude_server"] = "paused"
        assert (await docker.inspect("gustav_claude_server")).state is ContainerState.PAUSED
        assert (await docker.inspect("gustav_claude_server_old")).state is ContainerState.EXITED
        assert (await docker.inspect("claude_code")).state is ContainerState.MISSING     # a prefix is not a name
        host.states["opencode"] = "removing"
        assert (await docker.inspect("opencode")).state is ContainerState.EXITED
        assert host.calls == [("containers.list", {})] * 4

    run(test)


def test_start_stop_and_restart_send_containers_control() -> None:
    async def test(host: DockerHost, docker: HostopsEngine) -> None:
        await docker.stop("opencode")
        assert host.states["opencode"] == "exited"
        await docker.start("opencode")
        await docker.restart("gustav_claude_server")
        assert host.calls == [
            ("containers.control", {"container": "opencode", "action": "stop"}),
            ("containers.control", {"container": "opencode", "action": "start"}),
            ("containers.control", {"container": "gustav_claude_server", "action": "restart"})]

    run(test)


def test_failed_control_of_a_missing_container_is_container_missing() -> None:
    async def test(host: DockerHost, docker: HostopsEngine) -> None:
        with pytest.raises(ContainerMissingError):
            await docker.restart("gone")
        assert host.calls[-1] == ("containers.list", {})      # the check after FAILED

    run(test)


def test_failed_control_of_an_existing_container_is_docker_unavailable() -> None:
    async def test(host: DockerHost, docker: HostopsEngine) -> None:
        host.failed.add("containers.control")
        with pytest.raises(HostopsError) as info:
            await docker.restart("opencode")
        assert isinstance(info.value, DockerUnavailableError) and info.value.code == FAILED

    run(test)


def test_refusals_are_docker_unavailable() -> None:
    async def test(host: DockerHost, docker: HostopsEngine) -> None:
        host.not_granted.add("containers.control")
        with pytest.raises(HostopsError) as info:
            await docker.restart("opencode")
        assert isinstance(info.value, DockerUnavailableError) and info.value.code == NOT_GRANTED
        host.not_granted.add("containers.list")
        with pytest.raises(DockerUnavailableError, match="-32001"):
            await docker.inspect("opencode")
        host.not_granted.add("containers.watch")
        with pytest.raises(DockerUnavailableError, match="-32001"):
            async for _ in docker.events(["opencode", "gustav_claude_server"]):
                pass

    run(test)


def test_unreachable_hostops_is_docker_unavailable() -> None:
    async def test(host: DockerHost, docker: HostopsEngine) -> None:
        host.unreachable = True
        with pytest.raises(DockerUnavailableError, match="not reachable"):
            await docker.inspect("opencode")
        with pytest.raises(DockerUnavailableError, match="not reachable"):
            await docker.start("opencode")
        with pytest.raises(DockerUnavailableError, match="not reachable"):
            async for _ in docker.events(["opencode"]):
                pass

    run(test)


def test_events_give_the_lifecycle_events_until_the_stream_ends() -> None:
    async def test(host: DockerHost, docker: HostopsEngine) -> None:
        host.emit("opencode", "exec_start")                 # not a lifecycle event
        host.emit("opencode", "die", "137")
        host.emit("opencode", "start")
        received = [event async for event in docker.events(["opencode", "opencode"])]
        assert received == [ContainerEvent("opencode", "die", "137"), ContainerEvent("opencode", "start", None)]
        assert host.calls == [("containers.watch", {"containers": ["opencode"]})]
        assert [event async for event in docker.events(["opencode"])] == []

    run(test)


class OpenStream(AsyncEventStream):
    """A containers.watch stream that stays open: it gives each item of ``items`` until it is closed."""

    def __init__(self) -> None:
        self.items: asyncio.Queue[DockerObject | HostOpsError] = asyncio.Queue()
        self.closed = False

    async def _events(self) -> AsyncIterator[DockerObject]:
        while True:
            item = await self.items.get()
            if isinstance(item, HostOpsError):
                raise item
            yield item

    def __aiter__(self) -> AsyncIterator[DockerObject]:
        return self._events()

    async def aclose(self) -> None:
        self.closed = True


def open_streams(names: list[str]) -> tuple[HostopsEngine, dict[str, OpenStream]]:
    """An engine on a mock of the client of hostops, with one open watch stream for each name."""
    streams = {name: OpenStream() for name in names}
    lister = create_autospec(AsyncHostOps, instance=True)
    lister.containers_watch.side_effect = lambda container: streams[container]
    return HostopsEngine(lister=lister, controller=lister), streams


def test_events_merge_one_open_watch_stream_for_each_container() -> None:
    async def main() -> None:
        docker, streams = open_streams(["opencode", "gustav_claude_server"])
        received: list[ContainerEvent] = []

        async def read() -> None:
            async for event in docker.events(["opencode", "gustav_claude_server", "opencode"]):
                received.append(event)

        reader = asyncio.create_task(read())
        streams["opencode"].items.put_nowait(docker_event(name="opencode", action="die", exit_code="137"))
        streams["gustav_claude_server"].items.put_nowait(docker_event(name="gustav_claude_server", action="start"))
        streams["gustav_claude_server"].items.put_nowait(docker_event(name="opencode", action="start"))  # other name
        await until(lambda: len(received) == 2)
        assert ContainerEvent("opencode", "die", "137") in received
        assert ContainerEvent("gustav_claude_server", "start", None) in received
        reader.cancel()
        await asyncio.wait([reader])
        assert all(stream.closed for stream in streams.values())
        assert not await pending_tasks()
    asyncio.run(main())


def test_failed_watch_ends_the_events_with_an_error_and_closes_the_other_streams() -> None:
    async def main() -> None:
        docker, streams = open_streams(["opencode", "gustav_claude_server"])
        streams["opencode"].items.put_nowait(NotGrantedError("containers.watch", "not granted", NOT_GRANTED))
        with pytest.raises(HostopsError, match="not granted"):
            async for _ in docker.events(["opencode", "gustav_claude_server"]):
                pass
        assert all(stream.closed for stream in streams.values())
        assert not await pending_tasks()
    asyncio.run(main())


def test_broker_controls_the_agent_through_hostops(tmp_path: Path, store: CredentialStore) -> None:
    async def main() -> None:
        tls = make_tls(tmp_path / "tls")
        agent = FakeAgent()
        host = DockerHost()
        await agent.start()
        broker = Broker(settings_for(agent, tls), store, server_context(tls.cert, tls.key_pem, tmp_path / "scratch"),
                        docker=engine(host=host))
        await broker.start()
        try:
            await until(lambda: host.watches(CONTAINER) >= 1 and agent.open_agent_streams == 1)
            client = abc_.HttpBrokerClient(f"https://127.0.0.1:{broker.port}", "broker-user", "broker-test-password",
                                           "client-1", cert_file=tls.cert, heartbeat_timeout=30, reconnect_interval=0.1,
                                           request_timeout=5)
            async with client as bc:
                [info] = await bc.list_agents()
                assert info.container_state is abc_.ContainerState.RUNNING
                notices: list[str] = []

                async def read() -> None:
                    async for item in bc.events():
                        if isinstance(item, abc_.NoticeEvent):
                            notices.append(item.text)

                reader = asyncio.create_task(read())
                await until(lambda: broker.proxy.hub.count == 1)
                result = await bc.restart_agent("claude")
                assert result.container_state is abc_.ContainerState.RUNNING
                await until(lambda: "container restarted" in notices)
                assert notices == ["container ended, exit code 0", "container started", "container restarted"]
                reader.cancel()
                await asyncio.wait([reader])
            assert host.actions == [(CONTAINER, "restart")]
            assert host.watches("opencode") == 0      # the agent opencode is disabled
        finally:
            await broker.stop()
            await agent.stop()
        assert not await pending_tasks()
    asyncio.run(main())
