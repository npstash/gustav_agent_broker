"""The skeleton of the service: the package imports and the default configuration has all keys."""
from pathlib import Path

import gustav_agent_broker_service
from gustav_agent_broker_service import config as cfg

CONFIG_FILE = Path(__file__).resolve().parent.parent / "config" / "config.yaml"


def test_package_imports() -> None:
    assert gustav_agent_broker_service.__doc__


def test_default_configuration_follows_the_design() -> None:
    conf = cfg.ConfigFile(CONFIG_FILE)
    assert conf.get_str("server.host") == "0.0.0.0"
    assert conf.get_int("server.port") == 38443
    assert conf.get_int("streams.heartbeat_interval_s") == 15
    assert conf.get_int("streams.queue_limit") == 100
    assert conf.section("docker") == {"hostops": "/run/maya/hostops.sock"}
    assert conf.get_list("language.languages") == ["en", "pl"]
    assert conf.get_float("language.threshold") == 0.70
    assert conf.get_int("language.min_words") == 4
    assert conf.get_str_map("credentials.secrets.claude_username") == {
        "system": "", "key": "username", "env": "GUSTAV_AGENT_BROKER_CLAUDE_USERNAME"}
    assert conf.get_str_map("credentials.secrets.claude_password") == {
        "system": "", "key": "password", "env": "GUSTAV_AGENT_BROKER_CLAUDE_PASSWORD"}
    assert conf.get_str("agents.claude.url") == "http://gustav_claude_server:38444"
    assert conf.get_str("agents.opencode.url") == "http://opencode:4096"
    assert conf.get_str("agents.claude.provider") == "agent_api"
    assert conf.get_str("agents.opencode.container") == "opencode"
    assert (conf.get_str("database.host"), conf.get_int("database.port")) == ("postgres", 5432)
    assert conf.get_str("database.name") == conf.get_str("database.role") == "gustav_agent_broker"
    assert (conf.get_float("deletions.retry_min_s"), conf.get_float("deletions.retry_max_s")) == (60, 3600)
    assert conf.get_str("credentials.vault") == ""
    assert conf.get_str("credentials.socket") == ""


def test_committed_configuration_names_no_system() -> None:
    """The project names no system of a secret: the local file of the host gives it."""
    conf = cfg.ConfigFile(CONFIG_FILE)
    refs = conf.section("credentials.secrets")
    assert set(refs) == {"api_username", "api_password", "opencode_password", "claude_username",
                         "claude_password", "database_password"}
    for ref in refs.values():
        assert isinstance(ref, dict) and set(ref) == {"system", "key", "env"} and ref["system"] == ""

