"""The configuration of the broker service.

``config/config.yaml`` holds the default values. The optional local file ``local.yaml`` of the configuration
folder ``${XDG_CONFIG_HOME:-$HOME/.config}/gustav_agent_broker/`` replaces values of the same keys. A local file cannot add a key,
so it cannot add an agent.
"""
from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from gustav_agent_broker_client import RECONNECT_INTERVAL_S
from gustav_agent_broker_client.jsontypes import JsonValue

from . import config as cfg

PROJECT = Path(__file__).resolve().parents[2]
CONFIG_FILE = PROJECT / "config" / "config.yaml"
# The folder of the service below each XDG base folder.
APP_FOLDER = Path("gustav_agent_broker")


def xdg_folder(variable: str, default: str) -> Path:
    """The folder of the service below the XDG base folder of ``variable``, e.g. XDG_CONFIG_HOME."""
    base = os.environ.get(variable) or str(Path.home() / default)
    return Path(base) / APP_FOLDER


CONFIG_FOLDER = xdg_folder("XDG_CONFIG_HOME", ".config")
LOCAL_CONFIG = CONFIG_FOLDER / "local.yaml"

PROVIDERS = ("agent_api", "opencode")


class SecretName(StrEnum):
    """The secrets of the service: the keys of ``credentials.secrets``."""
    API_USERNAME = "api_username"
    API_PASSWORD = "api_password"
    OPENCODE_PASSWORD = "opencode_password"
    CLAUDE_USERNAME = "claude_username"
    CLAUDE_PASSWORD = "claude_password"
    DATABASE_PASSWORD = "database_password"


# The timeouts of the broker:
# - The broker waits AGENT_REQUEST_TIMEOUT for an answer of an agent, less than the request timeout of the client (15 s).
AGENT_REQUEST_TIMEOUT_S = 10.0
# - The broker waits DOCKER_INSPECT_TIMEOUT for an inspect of a container.
DOCKER_INSPECT_TIMEOUT_S = 10.0
# - The broker waits DOCKER_CONTROL_TIMEOUT for start, stop and restart. It is less than AGENT_CONTROL_TIMEOUT (60 s)
#   of the client, so that the client gets the answer of the broker.
DOCKER_CONTROL_TIMEOUT_S = 55.0
# - A delete call waits DELETION_ANSWER_WAIT for the first try of the deletion, less than the request timeout of the
#   client (15 s).
DELETION_ANSWER_WAIT_S = 10.0


def hosts(value: JsonValue) -> tuple[str, ...]:
    """The addresses of ``server.host``: one text, or a list of one or more different texts."""
    values = [value] if isinstance(value, str) else value
    if not isinstance(values, list) or not values:
        raise cfg.ConfigError("give an address, or a list of one or more addresses")
    result = [v for v in values if isinstance(v, str) and v]
    if len(result) != len(values) or len(set(result)) != len(result):
        raise cfg.ConfigError("each address must be a text that is not empty, and each address only one time")
    return tuple(result)


def _hosts(value: JsonValue) -> None:
    hosts(value)


def _socket_path(value: JsonValue) -> None:
    if not isinstance(value, str) or (value and not value.startswith("/")):
        raise cfg.ConfigError("give an absolute socket path, or an empty text for none")


def _text(value: JsonValue) -> None:
    if not isinstance(value, str) or not value:
        raise cfg.ConfigError("give a text that is not empty")


def _hostops_socket(value: JsonValue) -> None:
    if not isinstance(value, str) or not value.startswith("/"):
        raise cfg.ConfigError("give the absolute path of the socket of hostops")


def _agents(value: JsonValue) -> None:
    if not isinstance(value, dict) or not value:
        raise cfg.ConfigError("give one or more agents")
    for name, agent in value.items():
        if not isinstance(agent, dict):
            raise cfg.ConfigError(f"the agent {name} must be a mapping")
        if not isinstance(agent.get("enabled"), bool):
            raise cfg.ConfigError(f"the agent {name} needs enabled: true or false")
        for key in ("provider", "url", "container"):
            if not isinstance(agent.get(key), str) or not agent.get(key):
                raise cfg.ConfigError(f"the agent {name} needs the text {key}")
        if agent["provider"] not in PROVIDERS:
            raise cfg.ConfigError(f"the agent {name} has the unknown provider {agent['provider']}; "
                                  f"give one of: {', '.join(PROVIDERS)}")


VALIDATORS: dict[str, cfg.Validator] = {
    "server.host": _hosts,
    "server.port": cfg.number_range(0, 65535),
    "agents": _agents,
    "log.level": cfg.log_level,
    "streams.heartbeat_interval_s": cfg.number_range(0.001),
    "streams.queue_limit": cfg.number_range(1),
    "docker.hostops": _hostops_socket,
    "database.host": _text,
    "database.port": cfg.number_range(1, 65535),
    "database.name": _text,
    "database.role": _text,
    "deletions.retry_min_s": cfg.number_range(0.001),
    "deletions.retry_max_s": cfg.number_range(0.001),
    "language.threshold": cfg.number_range(0.0, 1.0),
    "language.min_words": cfg.number_range(1, 100),
    "credentials.vault": lambda value: None,
    "credentials.socket": _socket_path,
}


@dataclass(frozen=True)
class SecretRef:
    """One secret of ``credentials.secrets``: the system and the key in the vault, and the environment variable."""
    system: str
    key: str
    env: str


@dataclass(frozen=True)
class Credentials:
    """The ``credentials`` section. An empty ``socket``: no credential daemon, or CREDS_TRANSPORT_SOCKET."""
    vault: str = ""
    socket: str = ""
    secrets: Mapping[SecretName, SecretRef] = field(default_factory=dict)


@dataclass(frozen=True)
class AgentSettings:
    """One agent of the configuration (``agents.<name>``)."""
    name: str
    provider: str
    url: str
    container: str
    enabled: bool = True
    workspace_root: str = ""     # the provider opencode: the folder of the workspaces in its container


@dataclass(frozen=True)
class DatabaseSettings:
    """The ``database`` section: the address of PostgreSQL, the database and the role of the service."""
    host: str = "postgres"
    port: int = 5432
    name: str = "gustav_agent_broker"
    role: str = "gustav_agent_broker"


@dataclass(frozen=True)
class Settings:
    """The values that the service uses. The defaults are the defaults of the service."""
    agents: tuple[AgentSettings, ...]
    hosts: tuple[str, ...] = ("0.0.0.0",)
    port: int = 38443
    heartbeat_interval: float = 15.0
    queue_limit: int = 100
    hostops_socket: str = "/run/maya/hostops.sock"
    log_level: str = "INFO"
    reconnect_interval: float = RECONNECT_INTERVAL_S
    agent_request_timeout: float = AGENT_REQUEST_TIMEOUT_S
    docker_inspect_timeout: float = DOCKER_INSPECT_TIMEOUT_S
    docker_control_timeout: float = DOCKER_CONTROL_TIMEOUT_S
    languages: tuple[str, ...] = ("en", "pl")
    language_threshold: float = 0.70
    language_min_words: int = 4
    reply_replay: float = 600.0
    credentials: Credentials = field(default_factory=Credentials)
    database: DatabaseSettings = field(default_factory=DatabaseSettings)
    deletion_answer_wait: float = DELETION_ANSWER_WAIT_S
    deletion_retry_min: float = 60.0
    deletion_retry_max: float = 3600.0


def secret_ref(conf: cfg.ConfigFile, name: SecretName) -> SecretRef:
    """The secret ``name`` of ``credentials.secrets``."""
    key = f"credentials.secrets.{name}"
    try:
        fields = conf.get_str_map(key)
    except KeyError:
        raise cfg.ConfigError(f"{key} is missing") from None
    if set(fields) != {"system", "key", "env"} or not fields["key"] or not fields["env"]:
        raise cfg.ConfigError(f"{key} must be {{system: <system>, key: <secret key>, env: <variable>}}")
    return SecretRef(system=fields["system"], key=fields["key"], env=fields["env"])


def credentials(conf: cfg.ConfigFile) -> Credentials:
    """The ``credentials`` section with each secret of SecretName."""
    return Credentials(vault=conf.get_str("credentials.vault"), socket=conf.get_str("credentials.socket"),
                       secrets={name: secret_ref(conf, name) for name in SecretName})


def load(path: Path = CONFIG_FILE, local_path: Path | None = LOCAL_CONFIG) -> cfg.ConfigFile:
    """Load the default values and the local values of this machine. Raise ConfigError for a wrong value."""
    return cfg.ConfigFile(path, VALIDATORS, local_path=local_path)


def from_config(conf: cfg.ConfigFile) -> Settings:
    """The settings of a checked configuration."""
    agents: list[AgentSettings] = []
    for name in conf.section("agents"):
        prefix = f"agents.{name}."
        root = conf.get(prefix + "workspace_root", "")
        agents.append(AgentSettings(name, conf.get_str(prefix + "provider"), conf.get_str(prefix + "url"),
                                    conf.get_str(prefix + "container"), enabled=conf.get_bool(prefix + "enabled"),
                                    workspace_root=root if isinstance(root, str) else ""))
    return Settings(
        agents=tuple(agents),
        credentials=credentials(conf),
        hosts=hosts(conf.get("server.host")),
        port=conf.get_int("server.port"),
        heartbeat_interval=conf.get_float("streams.heartbeat_interval_s"),
        queue_limit=conf.get_int("streams.queue_limit"),
        hostops_socket=conf.get_str("docker.hostops"),
        log_level=conf.get_str("log.level").upper(),
        languages=tuple(str(v) for v in conf.get_list("language.languages")),
        language_threshold=conf.get_float("language.threshold"),
        language_min_words=conf.get_int("language.min_words"),
        database=DatabaseSettings(host=conf.get_str("database.host"), port=conf.get_int("database.port"),
                                  name=conf.get_str("database.name"), role=conf.get_str("database.role")),
        deletion_retry_min=conf.get_float("deletions.retry_min_s"),
        deletion_retry_max=conf.get_float("deletions.retry_max_s"),
    )
