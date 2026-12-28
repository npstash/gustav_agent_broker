"""Start and stop the broker service.

``main`` reads the configuration, makes the credential store of maya-creds, preloads each configured secret and
runs the broker until SIGTERM or SIGINT. The database of the broker holds only the open deletions.
"""
from __future__ import annotations

import asyncio
import signal

from aiohttp import web
from maya_creds import CredentialStore, CredentialStoreError, CredentialStoreFactory

from . import config as cfg
from . import hostops, logs, router, settings
from .api import Api
from .database import Database, DatabaseLogin, SchemaTooNewError
from .deletions import SCHEMA_UPDATES, Deleter, DeletionStore
from .language import TextLanguages, detector
from .provider import BasicLogin
from .proxy import EventProxy
from .settings import Credentials, SecretName, Settings
from .version import version

log = logs.get("broker")
# The wait of the aiohttp runner for open requests at the stop, in seconds.
SHUTDOWN_TIMEOUT_S = 2.0


def preload(store: CredentialStore, creds: Credentials) -> None:
    """Preload each secret of ``creds`` into ``store``. A missing secret raises SecretNotFoundError."""
    with store.preload() as block:
        for ref in creds.secrets.values():
            block.read(vault=creds.vault, system=ref.system, key=ref.key, env=ref.env)


def read_secret(store: CredentialStore, creds: Credentials, name: SecretName) -> str:
    """The value of the secret ``name`` of ``creds``."""
    ref = creds.secrets[name]
    return store.get_secret(vault=creds.vault, system=ref.system, key=ref.key)


class Broker:
    """The broker service: the API, the router, the event proxy and the container control through hostops.

    ``store`` gives the secrets of ``conf.credentials``: the API login, the logins at the agents and at the database.
    ``docker`` replaces the container control on HOSTOPS_SOCKET, e.g. with a fake client.
    """

    def __init__(self, conf: Settings, store: CredentialStore, docker: hostops.HostopsEngine | None = None):
        self.settings = conf
        if docker is None:
            docker = hostops.on_socket(socket_path=conf.hostops_socket, inspect_timeout=conf.docker_inspect_timeout,
                                       control_timeout=conf.docker_control_timeout)
        self.docker = docker
        creds = conf.credentials
        claude_login = BasicLogin(username=read_secret(store, creds, SecretName.CLAUDE_USERNAME),
                                  password=read_secret(store, creds, SecretName.CLAUDE_PASSWORD))
        self.router = router.build(settings=conf, factories=router.factories(
            opencode_password=read_secret(store, creds, SecretName.OPENCODE_PASSWORD), claude_login=claude_login))
        languages = TextLanguages(detector(conf.languages, conf.language_threshold), conf.languages[0],
                                   conf.language_min_words)
        self.proxy = EventProxy(self.router, self.docker, heartbeat=conf.heartbeat_interval,
                                queue_limit=conf.queue_limit, reconnect_interval=conf.reconnect_interval,
                                languages=languages)
        self.database = Database(login=DatabaseLogin(
            host=conf.database.host, port=conf.database.port, name=conf.database.name, role=conf.database.role,
            password=read_secret(store, creds, SecretName.DATABASE_PASSWORD)), updates=SCHEMA_UPDATES)
        self.deleter = Deleter(store=DeletionStore(database=self.database), router=self.router,
                               answer_wait=conf.deletion_answer_wait, retry_min=conf.deletion_retry_min,
                               retry_max=conf.deletion_retry_max, session_deleted=self.proxy.forget_session)
        self.api = Api(self.router, self.docker, self.proxy, self.deleter, read_secret(store, creds, SecretName.API_USERNAME),
                       read_secret(store, creds, SecretName.API_PASSWORD))
        self._runner: web.AppRunner | None = None
        self.port: int | None = None

    async def start(self, host: str | None = None, port: int | None = None) -> int:
        """Wait for the database. Then open the providers, the upstream streams and the HTTP port on each address.

        Give the port.
        """
        await self.database.open()
        for entry in self.router.entries:
            await entry.provider.open()
        app = self.api.app()
        # handler_cancellation: a client that goes away cancels its stream at once.
        runner = web.AppRunner(app, handle_signals=False, handler_cancellation=True,
                               shutdown_timeout=SHUTDOWN_TIMEOUT_S, access_log=None)
        await runner.setup()
        self._runner = runner
        hosts = (host,) if host is not None else self.settings.hosts
        listen_port = port if port is not None else self.settings.port
        for address in hosts:
            await web.TCPSite(runner, address, listen_port).start()
            # Port 0: the first address gets a free port, and the other addresses use the same port.
            listen_port = int(runner.addresses[0][1])
        self.port = listen_port
        self.proxy.start()
        await self.deleter.start()
        log.info("Listening on %s, port %s, with the agents: %s", ", ".join(hosts), self.port,
                 ", ".join(e.name for e in self.router.entries) or "none")
        return self.port

    async def stop(self) -> None:
        """Close each stream, then the port and each connection to an agent and to Docker."""
        log.info("The broker stops")
        self.api.closing = True
        await self.proxy.close()
        runner, self._runner = self._runner, None
        if runner is not None:
            await runner.cleanup()
        await self.deleter.close()
        for entry in self.router.entries:
            await entry.provider.close()
        await self.docker.close()
        await self.database.close()

    async def _run_until(self, stop: asyncio.Event) -> None:
        """Start, then wait for ``stop``. ``stop`` also ends a start that waits for the database."""
        start = asyncio.create_task(self.start())
        stopped = asyncio.create_task(stop.wait())
        try:
            await asyncio.wait({start, stopped}, return_when=asyncio.FIRST_COMPLETED)
            if start.done():
                start.result()
                await stopped
        finally:
            start.cancel()
            stopped.cancel()
            await asyncio.wait({start, stopped})

    async def run(self) -> int:
        """Run until SIGTERM or SIGINT. Give the exit code."""
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        signals = (signal.SIGTERM, signal.SIGINT)
        for number in signals:
            loop.add_signal_handler(number, stop.set)
        try:
            await self._run_until(stop=stop)
        finally:
            for number in signals:
                loop.remove_signal_handler(number)
            await self.stop()
        return 0


def main() -> int:
    logs.setup()
    log.info("Agent Broker starts, version %s", version(settings.PROJECT))
    try:
        conf = settings.load()
        values = settings.from_config(conf)
        logs.setup(values.log_level)
        store = CredentialStoreFactory.default(socket=values.credentials.socket)
        preload(store, values.credentials)
        broker = Broker(values, store)
    except (cfg.ConfigError, CredentialStoreError, OSError) as exc:
        log.error("Start failed: %s", exc)
        return 1
    try:
        code = asyncio.run(broker.run())
    except SchemaTooNewError as exc:
        log.error("Start failed: %s", exc)
        code = 1
    except Exception:  # noqa: BLE001 - write the cause to the log
        log.exception("The broker stopped with an error")
        code = 1
    log.info("Agent Broker ends with exit code %s", code)
    return code
