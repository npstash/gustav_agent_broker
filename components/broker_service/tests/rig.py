"""The test rig: the real broker, a fake agent, the fake hostops client and the fake credential store.

The tests drive the broker with the real client library of the component client. Each test
runs its own event loop. The intervals are short, so no test sleeps long.
"""
from __future__ import annotations

import asyncio
import base64
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from dataclasses import dataclass
from pathlib import Path

import aiohttp
from docker_host import DockerHost
from fake_agent import FakeAgent
from maya_hostops_client.fake import async_fake_hostops
from maya_creds import CredentialStore, FakeSecret
import postgres_server
from yarl import URL

import gustav_agent_broker_client as abc_
from gustav_agent_broker_service.app import Broker
from gustav_agent_broker_service.hostops import HostopsEngine
from gustav_agent_broker_service.settings import (AgentSettings, Credentials, DatabaseSettings, SecretName, SecretRef,
                                                  Settings)

USERNAME = "broker-user"
PASSWORD = "broker-test-password"
CONTAINER = "gustav_claude_server"
NO_TIMEOUT = 30.0    # the heartbeat timeout of the clients: a slow machine causes no reconnect
RECONNECT = 0.1
TEST_TIMEOUT = 20.0
HOSTOPS_SOCKET = "hostops.sock"
OPENCODE_PASSWORD = "opencode-test-password"
CLAUDE_USERNAME = "claude-user"
CLAUDE_PASSWORD = "claude-test-password"
VAULT = "vault-example"
CREDENTIALS = Credentials(vault=VAULT, socket="/run/example/maya-creds-vaultkeeper-daemon.sock", secrets={
    SecretName.API_USERNAME: SecretRef(system="Example API 01", key="username", env="GUSTAV_AGENT_BROKER_API_USERNAME"),
    SecretName.API_PASSWORD: SecretRef(system="Example API 01", key="password", env="GUSTAV_AGENT_BROKER_API_PASSWORD"),
    SecretName.OPENCODE_PASSWORD: SecretRef(system="Example OpenCode 01", key="password",
                                            env="GUSTAV_AGENT_BROKER_OPENCODE_PASSWORD"),
    SecretName.CLAUDE_USERNAME: SecretRef(system="Example Claude 01", key="username",
                                          env="GUSTAV_AGENT_BROKER_CLAUDE_USERNAME"),
    SecretName.CLAUDE_PASSWORD: SecretRef(system="Example Claude 01", key="password",
                                          env="GUSTAV_AGENT_BROKER_CLAUDE_PASSWORD"),
    SecretName.DATABASE_PASSWORD: SecretRef(system="Example Database 01", key="password",
                                            env="GUSTAV_AGENT_BROKER_DATABASE_PASSWORD"),
})
# The values of the fake credential store for each secret of CREDENTIALS.
SECRET_VALUES = {SecretName.API_USERNAME: USERNAME, SecretName.API_PASSWORD: PASSWORD,
                 SecretName.OPENCODE_PASSWORD: OPENCODE_PASSWORD, SecretName.CLAUDE_USERNAME: CLAUDE_USERNAME,
                 SecretName.CLAUDE_PASSWORD: CLAUDE_PASSWORD,
                 SecretName.DATABASE_PASSWORD: postgres_server.PASSWORD}
# The header Authorization of the broker at the agent claude.
CLAUDE_AUTHORIZATION = "Basic " + base64.b64encode(f"{CLAUDE_USERNAME}:{CLAUDE_PASSWORD}".encode()).decode()
FAKE_SECRETS = [FakeSecret(vault=VAULT, system=CREDENTIALS.secrets[name].system, key=CREDENTIALS.secrets[name].key,
                           value=value) for name, value in SECRET_VALUES.items()]


def settings_for(agent: FakeAgent, *, heartbeat_interval: float = NO_TIMEOUT,
                 queue_limit: int = 100) -> Settings:
    return Settings(
        # The agent opencode is disabled, like in the default configuration: the broker does not serve it.
        agents=(AgentSettings("claude", "agent_api", agent.url, CONTAINER),
                AgentSettings("opencode", "opencode", "http://127.0.0.1:1", "opencode", enabled=False)),
        hosts=("127.0.0.1",), port=0, heartbeat_interval=heartbeat_interval, queue_limit=queue_limit,
        hostops_socket=HOSTOPS_SOCKET, reconnect_interval=RECONNECT, agent_request_timeout=2.0,
        docker_inspect_timeout=2.0, docker_control_timeout=2.0, credentials=CREDENTIALS,
        database=DatabaseSettings(host="127.0.0.1", port=postgres_server.current_port(), name=postgres_server.DATABASE,
                                  role=postgres_server.ROLE),
        deletion_answer_wait=3.0, deletion_retry_min=0.1, deletion_retry_max=0.4)


@dataclass
class Rig:
    broker: Broker
    agent: FakeAgent
    hostops: DockerHost

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.broker.port}"

    def client(self, client_id: str = "client-1", password: str = PASSWORD,
               heartbeat: float = NO_TIMEOUT) -> abc_.HttpBrokerClient:
        return abc_.HttpBrokerClient(self.url, USERNAME, password, client_id,
                                     heartbeat_timeout=heartbeat, reconnect_interval=RECONNECT, request_timeout=5)

    def auth_header(self, password: str = PASSWORD) -> str:
        return "Basic " + base64.b64encode(f"{USERNAME}:{password}".encode()).decode("ascii")

    async def raw(self, method: str, path: str, *, data: str | None = None,
                  authorization: str | None = "") -> tuple[int, str]:
        """One request without the client library. ``authorization=""`` sends the correct login."""
        headers = {"Authorization": self.auth_header() if authorization == "" else authorization} \
            if authorization is not None else {}
        async with aiohttp.ClientSession() as http:
            # encoded: the path goes to the broker as it is, e.g. with ``%2e%2e``.
            async with http.request(method, URL(self.url + path, encoded=True), data=data,
                                    headers=headers) as response:
                return response.status, await response.text()


def engine(host: DockerHost) -> HostopsEngine:
    """The container control of the broker on the fake hostops client of ``host``."""
    client = async_fake_hostops(host=host)
    return HostopsEngine(lister=client, controller=client)


def run(test: Callable[[Rig], Coroutine[object, object, None]], tmp_path: Path, store: CredentialStore, *,
        heartbeat_interval: float = NO_TIMEOUT, queue_limit: int = 100) -> None:
    """Start the fakes and the broker, run the test, stop all. Check that no task stays.

    ``store`` is the credential store of the test process (fixture ``store``).
    """
    async def main() -> None:
        agent = FakeAgent()
        hostops = DockerHost()
        await agent.start()
        broker = Broker(settings_for(agent, heartbeat_interval=heartbeat_interval, queue_limit=queue_limit), store,
                        docker=engine(host=hostops))
        await broker.start()
        rig = Rig(broker, agent, hostops)
        try:
            await until(lambda: agent.open_agent_streams == 1 and hostops.watches(CONTAINER) >= 1)
            await asyncio.wait_for(test(rig), TEST_TIMEOUT)
        finally:
            await broker.stop()
            await agent.stop()
        assert not await pending_tasks()
    asyncio.run(main())


async def pending_tasks() -> list[asyncio.Task[object]]:
    """The tasks that are not done, other than the current one. Wait at most 1 s for them to end."""
    current = asyncio.current_task()
    end = time.monotonic() + 1
    while True:
        pending = [t for t in asyncio.all_tasks()
                   if t is not current and not t.done()]
        if not pending or time.monotonic() > end:
            return pending
        await asyncio.sleep(0.01)


async def until(check: Callable[[], bool], timeout: float = 5) -> None:
    end = time.monotonic() + timeout
    while not check():
        if time.monotonic() > end:
            raise AssertionError("the condition did not become true")
        await asyncio.sleep(0.01)


class BrokerEvents:
    """Read the broker stream of a broker client in a task. The broker stream connects at the first read."""

    def __init__(self, client: abc_.HttpBrokerClient):
        self.queue: asyncio.Queue[abc_.BrokerEvent | abc_.InvalidEvent] = asyncio.Queue()
        self.task = asyncio.create_task(self._read(client))

    async def _read(self, client: abc_.HttpBrokerClient) -> None:
        async for item in client.events():
            self.queue.put_nowait(item)

    async def next(self, timeout: float = 5) -> abc_.BrokerEvent | abc_.InvalidEvent:
        return await asyncio.wait_for(self.queue.get(), timeout)

    async def close(self) -> None:
        self.task.cancel()
        await asyncio.wait([self.task])


async def next_item[T](items: AsyncIterator[T], timeout: float = 5) -> T:
    return await asyncio.wait_for(anext(items), timeout)
