"""The Docker values of the container control: the container state, the container info and the lifecycle events.

The module hostops gets these values from the host operation service hostops.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from gustav_agent_broker_client.models import ContainerState

from .errors import DockerUnavailableError

# The Docker events that the broker passes as lifecycle events.
# Docker sends "die" for each end of a container, for a stop and for a crash. The event "stop" is not used:
# the broker gives one event for each end and does not remember which stops it started itself.
LIFECYCLE_ACTIONS = ("start", "restart", "die")

# The Docker states that are not in ContainerState.
# "removing": the container does not run and goes away soon.
_OTHER_STATES = {"removing": ContainerState.EXITED}


@dataclass(frozen=True)
class ContainerInfo:
    """The state and the working directory of a container. ``working_dir`` is empty for a missing container."""
    state: ContainerState
    working_dir: str


@dataclass(frozen=True)
class ContainerEvent:
    """One event of the Docker event stream. ``exit_code`` is set only for ``die``."""
    container: str
    action: str
    exit_code: str | None


def container_state(value: object) -> ContainerState:
    """The ContainerState of a Docker state text. Raise DockerUnavailableError for an unknown state."""
    if isinstance(value, str):
        try:
            return ContainerState(value)
        except ValueError:
            if value in _OTHER_STATES:
                return _OTHER_STATES[value]
    raise DockerUnavailableError(f"unknown container state {value!r}")


def _object(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        return {}
    return {key: item for key, item in value.items() if isinstance(key, str)}


def parse_event(body: Mapping[str, object]) -> ContainerEvent | None:
    """The lifecycle event of a Docker event object, or None for another event."""
    event = _object(body)
    action = event.get("Action")
    attributes = _object(_object(event.get("Actor")).get("Attributes"))
    name = attributes.get("name")
    if event.get("Type") != "container" or action not in LIFECYCLE_ACTIONS or not isinstance(name, str):
        return None
    code = attributes.get("exitCode")
    return ContainerEvent(name, str(action), code if isinstance(code, str) and action == "die" else None)
