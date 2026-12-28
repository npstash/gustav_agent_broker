"""The secrets of the broker: the credentials section of local.yaml and the credential store of maya-creds.

The system names are invented. The fake store of the fixture ``store`` stands for the credential daemon and the vault.
"""
from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest
from docker_host import DockerHost
from fake_agent import FakeAgent
from maya_creds import CredentialStore, SecretNotFoundError
from rig import CREDENTIALS, SECRET_VALUES, engine, settings_for

from gustav_agent_broker_service import app, settings
from gustav_agent_broker_service import config as cfg
from gustav_agent_broker_service.app import Broker
from gustav_agent_broker_service.settings import AgentSettings, SecretName

LOCAL = f"""\
credentials:
  vault: {CREDENTIALS.vault}
  socket: {CREDENTIALS.socket}
  secrets:
    api_username: {{system: "Example API 01"}}
    api_password: {{system: "Example API 01"}}
    opencode_password: {{system: "Example OpenCode 01"}}
    claude_username: {{system: "Example Claude 01"}}
    claude_password: {{system: "Example Claude 01"}}
    database_password: {{system: "Example Database 01"}}
docker:
  hostops: /run/example/hostops.sock
"""


def write_local(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "local.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_local_file_gives_the_systems_and_the_sockets(tmp_path: Path) -> None:
    conf = settings.load(local_path=write_local(tmp_path, LOCAL))
    assert conf.unknown_keys == []
    values = settings.from_config(conf)
    assert values.hostops_socket == "/run/example/hostops.sock"
    assert values.credentials == CREDENTIALS


@pytest.mark.parametrize("key", ["docker.hostops", "credentials.socket"])
def test_sockets_must_be_absolute_paths(tmp_path: Path, key: str) -> None:
    section, name = key.split(".")
    with pytest.raises(cfg.ConfigError, match="absolute"):
        settings.load(local_path=write_local(tmp_path, f"{section}:\n  {name}: relative.sock\n"))


def test_each_secret_is_configured_also_with_opencode_disabled(tmp_path: Path) -> None:
    values = settings.from_config(settings.load(local_path=write_local(tmp_path, LOCAL)))
    assert not any(agent.enabled for agent in values.agents if agent.provider == "opencode")
    assert set(values.credentials.secrets) == set(SecretName)


def test_store_gives_the_preloaded_value_of_each_secret(store: CredentialStore) -> None:
    for name, value in SECRET_VALUES.items():
        assert app.read_secret(store, CREDENTIALS, name) == value


def test_missing_secret_raises(store: CredentialStore) -> None:
    ref = dataclasses.replace(CREDENTIALS.secrets[SecretName.API_USERNAME], key="no_such_key")
    creds = dataclasses.replace(CREDENTIALS, secrets={**CREDENTIALS.secrets, SecretName.API_USERNAME: ref})
    with pytest.raises(SecretNotFoundError):
        app.read_secret(store, creds, SecretName.API_USERNAME)


@pytest.mark.parametrize("enabled", [True, False])
def test_broker_is_not_made_without_the_opencode_password(store: CredentialStore, enabled: bool) -> None:
    ref = dataclasses.replace(CREDENTIALS.secrets[SecretName.OPENCODE_PASSWORD], key="no_such_key")
    creds = dataclasses.replace(CREDENTIALS, secrets={**CREDENTIALS.secrets, SecretName.OPENCODE_PASSWORD: ref})
    conf = dataclasses.replace(
        settings_for(agent=FakeAgent()), credentials=creds,
        agents=(AgentSettings(name="opencode", provider="opencode", url="http://127.0.0.1:1", container="opencode",
                              enabled=enabled),))
    with pytest.raises(SecretNotFoundError):
        Broker(conf=conf, store=store, docker=engine(host=DockerHost()))
