"""The configuration module: read, write, validators and paths."""
from pathlib import Path

import pytest

from gustav_agent_broker_client.jsontypes import JsonValue
from gustav_agent_broker_service import config as cfg

SAMPLE = """\
# top comment
streams:
  heartbeat_interval_s: 15   # idle time
language:
  languages: [a, b]
"""


def test_config_get_set_keeps_comments(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(SAMPLE, encoding="utf-8")
    conf = cfg.ConfigFile(path)
    assert conf.get_int("streams.heartbeat_interval_s") == 15
    assert conf.get_list("language.languages") == ["a", "b"]
    conf.set("streams.heartbeat_interval_s", 20)
    text = path.read_text(encoding="utf-8")
    assert "# top comment" in text and "# idle time" in text and "heartbeat_interval_s: 20" in text
    with pytest.raises(cfg.ConfigError):
        conf.set("streams.heartbeat_interval_s", "x")
    with pytest.raises(cfg.ConfigError):
        cfg.ConfigFile(tmp_path / "missing.yaml")


def test_config_validator_at_load(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(SAMPLE, encoding="utf-8")
    with pytest.raises(cfg.ConfigError):
        cfg.ConfigFile(path, {"streams.heartbeat_interval_s": cfg.number_range(high=10)})
    with pytest.raises(cfg.ConfigError):
        cfg.ConfigFile(path, {"no.such.key": cfg.log_level})


def test_secret_ref() -> None:
    cfg.secret_ref({"system": "a", "key": "b"})
    cfg.secret_ref({"env": "A_VARIABLE"})
    cfg.secret_ref({"key": "b"})                 # the local file of the host adds the system
    bad_refs: list[JsonValue] = [{"system": "a"}, {"key": "b", "other": "c"}, {"key": ""}, {}]
    for bad in bad_refs:
        with pytest.raises(cfg.ConfigError):
            cfg.secret_ref(bad)


SECRETS_SAMPLE = """\
listen:
  port: 1
credentials:
  vault: ""
  secrets:
    token: {key: token, env: EXAMPLE_TOKEN}   # the project names no system
"""


def test_local_file_adds_the_system_to_a_secret_reference(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(SECRETS_SAMPLE, encoding="utf-8")
    local = tmp_path / "local.yaml"
    local.write_text("credentials:\n  secrets:\n    token: {system: \"Example System 01\"}\nlisten:\n  new: 2\n",
                     encoding="utf-8")
    conf = cfg.ConfigFile(path, {"credentials.secrets.token": cfg.secret_ref}, local_path=local)
    assert conf.get_str_map("credentials.secrets.token") == {
        "key": "token", "env": "EXAMPLE_TOKEN", "system": "Example System 01"}
    assert conf.unknown_keys == ["listen.new"]   # a mapping without a validator gets no new key


def test_local_field_of_a_secret_reference_is_checked(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(SECRETS_SAMPLE, encoding="utf-8")
    local = tmp_path / "local.yaml"
    local.write_text("credentials:\n  secrets:\n    token: {other: x}\n", encoding="utf-8")
    with pytest.raises(cfg.ConfigError):
        cfg.ConfigFile(path, {"credentials.secrets.token": cfg.secret_ref}, local_path=local)


def test_resolve_path(tmp_path: Path) -> None:
    assert cfg.resolve_path(tmp_path, "x/y") == (tmp_path / "x" / "y").resolve()
    assert cfg.resolve_path(tmp_path, str(tmp_path)) == tmp_path
