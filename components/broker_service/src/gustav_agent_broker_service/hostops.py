"""Container control through the host operation service hostops and its asyncio client library.

The container of the broker has no Docker socket. The client of hostops sends each request to the Unix socket of
hostops (JSON-RPC 2.0), on its own connection:

- ``inspect``: ``containers.list``. The broker selects the container with the exact name.
- ``start``, ``stop``, ``restart``: ``containers.control`` with the container and the action.
- ``events``: one ``containers.watch`` stream for each container. The engine merges the streams.

Each error of the client is a ``HostOpsError``. The engine gives it as a DockerUnavailableError.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable

from gustav_agent_broker_client.models import ContainerState
from gustav_hostops_client import (AsyncHostOps, ContainerAction, FailedError, HostOpsError, Timeouts,
                                   async_hostops_client)

from . import logs
from .docker import ContainerEvent, ContainerInfo, container_state, parse_event
from .errors import ContainerMissingError, DockerUnavailableError

log = logs.get("hostops")

# The largest answer line: containers.list gives each container of the host.
LINE_MAX = 16 * 1024 * 1024

type _Item = ContainerEvent | DockerUnavailableError | None


class HostopsError(DockerUnavailableError):
    """The client of hostops failed. ``code`` is the JSON-RPC error code of hostops, or None for a client error."""

    def __init__(self, error: HostOpsError):
        super().__init__(str(error))
        self.code = error.code


class HostopsEngine:
    """The container control through hostops.

    ``lister`` gives containers.list and containers.watch; ``controller`` gives containers.control. Two clients
    give two time limits.

    Errors: ContainerMissingError if no container has the name; DockerUnavailableError if hostops is not reachable,
    refuses the call or gives an unexpected answer.
    """

    def __init__(self, lister: AsyncHostOps, controller: AsyncHostOps):
        self.lister = lister
        self.controller = controller

    async def close(self) -> None:
        """Nothing to close: each request has its own connection, and each stream closes with its iterator."""

    async def inspect(self, name: str) -> ContainerInfo:
        """The state of the container with exactly this name, from containers.list."""
        try:
            containers = await self.lister.containers_list()
        except HostOpsError as exc:
            raise HostopsError(error=exc) from None
        for item in containers:
            names = item.get("Names")
            if isinstance(names, (list, tuple)) and f"/{name}" in names:
                return ContainerInfo(container_state(item.get("State")), "")
        return ContainerInfo(ContainerState.MISSING, "")

    async def _control(self, name: str, action: ContainerAction) -> None:
        try:
            await self.controller.containers_control(container=name, action=action)
        except FailedError as exc:
            # hostops gives "failed" for a container that does not exist, and for a Docker error.
            if (await self.inspect(name)).state is ContainerState.MISSING:
                raise ContainerMissingError(f"no container {name}") from None
            raise HostopsError(error=exc) from None
        except HostOpsError as exc:
            raise HostopsError(error=exc) from None
        log.info("Container %s: %s", name, action)

    async def start(self, name: str) -> None:
        await self._control(name, "start")

    async def stop(self, name: str) -> None:
        await self._control(name, "stop")

    async def restart(self, name: str) -> None:
        await self._control(name, "restart")

    async def events(self, names: Iterable[str]) -> AsyncIterator[ContainerEvent]:
        """Merge one containers.watch stream for each container: one grant entry of hostops gives one container.

        End when one stream ends. Raise DockerUnavailableError when one stream does not open, is refused or breaks.
        The other streams then close too.
        """
        wanted = sorted(set(names))
        if not wanted:
            return
        queue: asyncio.Queue[_Item] = asyncio.Queue()
        tasks = [asyncio.create_task(self._watch(name, queue), name=f"hostops watch {name}") for name in wanted]
        try:
            while True:
                item = await queue.get()
                if item is None:
                    return
                if isinstance(item, DockerUnavailableError):
                    raise item
                yield item
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.wait(tasks)

    async def _watch(self, name: str, queue: asyncio.Queue[_Item]) -> None:
        """Put each lifecycle event of one container into ``queue``. Put None at the end, or the error."""
        stream = self.lister.containers_watch(container=name)
        try:
            async for body in stream:
                event = parse_event(body=body)
                if event is not None and event.container == name:
                    queue.put_nowait(event)
            queue.put_nowait(None)
        except HostOpsError as exc:
            queue.put_nowait(HostopsError(error=exc))
        finally:
            await stream.aclose()


def on_socket(socket_path: str, *, inspect_timeout: float, control_timeout: float) -> HostopsEngine:
    """The engine on the Unix socket of hostops. ``inspect_timeout`` also limits the time to connect."""
    def client(request_s: float) -> AsyncHostOps:
        timeouts = Timeouts(connect_s=inspect_timeout, request_s=request_s)
        return async_hostops_client(socket_path=socket_path, timeouts=timeouts, line_max=LINE_MAX)

    return HostopsEngine(lister=client(request_s=inspect_timeout), controller=client(request_s=control_timeout))
