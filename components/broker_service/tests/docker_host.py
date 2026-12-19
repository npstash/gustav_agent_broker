"""The Docker side of the fake host of the hostops client: container states, lifecycle events and control.

The verified fake of gustav_hostops_client gives the protocol: the methods, the parameter checks, the errors and the
record of each call. This FakeHost adds what Docker does on the host:

- ``states`` maps a container name to its Docker state. Each call makes ``containers`` from it.
- ``emit`` adds a Docker event. The next containers.watch call of the container gives it, one time only. A watch
  of the fake ends after its events: the broker then watches again.
- containers.control changes the state as Docker does and emits its events.
- ``unreachable`` makes each call fail as a socket that does not exist.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from gustav_hostops_client import DockerObject, TransportError
from gustav_hostops_client.fake import FakeHost


def docker_event(name: str, action: str, exit_code: str | None = None) -> DockerObject:
    """One Docker event of a container, as the Docker Engine API gives it."""
    attributes: dict[str, str] = {"name": name, "image": "test"}
    if exit_code is not None:
        attributes["exitCode"] = exit_code
    return {"Type": "container", "Action": action, "status": action, "id": "c0ffee",
            "Actor": {"ID": "c0ffee", "Attributes": attributes}, "scope": "local", "time": 1}


def _states() -> dict[str, str]:
    return {"gustav_claude_server": "running", "opencode": "running", "gustav_claude_server_old": "exited"}


@dataclass
class DockerHost(FakeHost):
    states: dict[str, str] = field(default_factory=_states)
    unreachable: bool = False
    pending: dict[str, list[DockerObject]] = field(default_factory=dict)

    def call(self, method: str, **params: object) -> None:
        if self.unreachable:
            raise TransportError(method, "the daemon is not reachable")
        self.containers = [{"Id": f"id-{name}", "Names": [f"/{name}"], "Image": "test", "State": state,
                            "Status": "Up 1 second"} for name, state in self.states.items()]
        if method == "containers.watch":
            containers = params.get("containers")
            name = containers[0] if isinstance(containers, list) and containers else ""
            self.events[str(name)] = self.pending.pop(str(name), [])
        super().call(method, **params)
        container, action = params.get("container"), params.get("action")
        if method == "containers.control" and isinstance(container, str) and container in self.states \
                and isinstance(action, str):
            self._act(name=container, action=action)

    @property
    def actions(self) -> list[tuple[str, str]]:
        """The container and the action of each containers.control call."""
        return [(str(params.get("container")), str(params.get("action"))) for method, params in self.calls
                if method == "containers.control"]

    def watches(self, name: str) -> int:
        """The number of containers.watch calls for the container."""
        return sum(1 for method, params in self.calls
                   if method == "containers.watch" and params.get("containers") == [name])

    def emit(self, name: str, action: str, exit_code: str | None = None) -> None:
        """Add one Docker event of the container for its next watch."""
        self.pending.setdefault(name, []).append(docker_event(name=name, action=action, exit_code=exit_code))

    def _act(self, name: str, action: str) -> None:
        """Change the state as Docker does, and emit its events."""
        running = self.states[name] == "running"
        if action in ("stop", "restart") and running:
            self.emit(name=name, action="die", exit_code="0")
            self.emit(name=name, action="stop")
        if action == "start" and running or action == "stop" and not running:
            return
        self.states[name] = "exited" if action == "stop" else "running"
        if action in ("start", "restart"):
            self.emit(name=name, action="start")
        if action == "restart":
            self.emit(name=name, action="restart")
