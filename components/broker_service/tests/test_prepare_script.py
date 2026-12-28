"""prepare.sh: the logic of the host script, in a temporary copy of the deploy files.

A fake ``docker`` records each call. No test calls the real Docker engine. HOME and the XDG configuration folder
are temporary folders.
"""
from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest
from ruamel.yaml import YAML

PROJECT = Path(__file__).resolve().parents[3]
FILES = ("prepare.sh", "compose.yaml")
# A fake docker. It records its arguments in the file named by FAKE_DOCKER_LOG.
FAKE_DOCKER = """#!/usr/bin/env bash
printf 'docker %s\\n' "$*" >> "$FAKE_DOCKER_LOG"
exit 0
"""
# A fake id: prepare.sh stops if the user is not in the group docker. The other calls go to the real id.
FAKE_ID = """#!/usr/bin/env bash
if [[ "$*" == "-nG" ]]; then printf '%s docker\\n' "$(/usr/bin/id -nG)"; else exec /usr/bin/id "$@"; fi
"""


@dataclass
class Layout:
    base: Path
    project: Path
    docker_log: Path
    bin: Path
    home: Path

    @property
    def config_dir(self) -> Path:
        return self.home / ".config" / "gustav_agent_broker"

    @property
    def deploy_dir(self) -> Path:
        return self.home / "containers" / "gustav_agent_broker"

    def run(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = {**os.environ, "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}", "FAKE_DOCKER_LOG": str(self.docker_log),
               "HOME": str(self.home)}
        env.pop("XDG_CONFIG_HOME", None)
        return subprocess.run(["bash", str(self.project / "prepare.sh"), *args], capture_output=True, text=True, env=env)

    def docker_calls(self) -> list[str]:
        return self.docker_log.read_text().splitlines() if self.docker_log.exists() else []

    def env_lines(self) -> list[str]:
        return (self.deploy_dir / ".env").read_text().splitlines()


@pytest.fixture
def layout(tmp_path: Path) -> Layout:
    """A copy of the deploy files of the project, and a fake docker."""
    base = tmp_path / "work"
    project = base / "release"
    project.mkdir(parents=True)
    for name in FILES:
        shutil.copy2(PROJECT / name, project / name)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(FAKE_DOCKER)
    (bin_dir / "docker").chmod(0o755)
    (bin_dir / "id").write_text(FAKE_ID)
    (bin_dir / "id").chmod(0o755)
    home = tmp_path / "home"
    home.mkdir()
    return Layout(base, project, tmp_path / "docker.log", bin_dir, home)


def test_script_syntax() -> None:
    assert subprocess.run(["bash", "-n", str(PROJECT / "prepare.sh")]).returncode == 0
    assert os.access(PROJECT / "prepare.sh", os.X_OK)


def test_dry_run_changes_nothing(layout: Layout) -> None:
    result = layout.run("--dry-run")
    assert result.returncode == 0, result.stderr
    assert "prepare: would run: cp " in result.stdout
    assert layout.docker_calls() == []
    assert not layout.deploy_dir.exists() and not layout.config_dir.exists()


def test_compose_variables(layout: Layout) -> None:
    result = layout.run("--dry-run")
    assert result.returncode == 0, result.stderr
    assert f"  HOST_UID={os.getuid()}" in result.stdout and f"  HOST_GID={os.getgid()}" in result.stdout
    assert f"  HOST_CONFIG_HOME={layout.home / '.config'}" in result.stdout
    assert "VAULT_DIR" not in result.stdout and "DOCKER" not in result.stdout and "COMPOSE_FILE" not in result.stdout


def test_missing_override_file_stops(layout: Layout) -> None:
    result = layout.run("--dry-run", "--override", str(layout.base / "no-such-override.yaml"))
    assert result.returncode != 0
    assert "no-such-override.yaml does not exist" in result.stderr


def test_unknown_option_is_a_usage_error(layout: Layout) -> None:
    result = layout.run("--other")
    assert result.returncode == 2 and "usage" in result.stderr


def test_run_with_override_writes_the_deploy_folder(layout: Layout) -> None:
    override = layout.base / "override.yaml"
    override.write_text("services: {}\n")
    result = layout.run("--override", str(override))
    assert result.returncode == 0, result.stderr
    assert layout.docker_calls() == []
    assert layout.config_dir.is_dir()
    assert (layout.deploy_dir / "compose.yaml").read_text() == (PROJECT / "compose.yaml").read_text()
    assert (layout.deploy_dir / "compose.override.yaml").read_text() == "services: {}\n"
    env_lines = layout.env_lines()
    assert env_lines[1:] == [f"HOST_UID={os.getuid()}", f"HOST_GID={os.getgid()}",
                             f"HOST_CONFIG_HOME={layout.home / '.config'}"]


def test_run_without_override_removes_an_old_override(layout: Layout) -> None:
    layout.deploy_dir.mkdir(parents=True)
    (layout.deploy_dir / "compose.override.yaml").write_text("old")
    result = layout.run()
    assert result.returncode == 0, result.stderr
    assert not (layout.deploy_dir / "compose.override.yaml").exists()


def load_yaml(path: Path) -> dict[str, object]:
    data = YAML(typ="safe").load(path.read_text())
    assert isinstance(data, dict)
    return data


def broker_service(path: Path) -> dict[str, object]:
    services = load_yaml(path)["services"]
    assert isinstance(services, dict) and isinstance(services["broker"], dict)
    return services["broker"]


def test_compose_file_is_ready_for_hostops_and_the_credential_daemon() -> None:
    broker = broker_service(PROJECT / "compose.yaml")
    assert broker["image"] == "ghcr.io/npstash/gustav_agent_broker:<version>"
    assert broker["read_only"] is True and broker["security_opt"] == ["no-new-privileges:true"]
    tmpfs = broker["tmpfs"]
    assert isinstance(tmpfs, list) and any(str(t).startswith("/tmp:") for t in tmpfs)
    assert "group_add" not in broker
    text = (PROJECT / "compose.yaml").read_text()
    assert "docker.sock" not in text and "DOCKER_GID" not in text


def test_compose_file_joins_the_networks_gustav_and_agents() -> None:
    compose = load_yaml(PROJECT / "compose.yaml")
    assert broker_service(PROJECT / "compose.yaml")["networks"] == ["gustav", "agents"]
    assert compose["networks"] == {"gustav": {"name": "gustav"}, "agents": {"name": "agents"}}
    assert "ports" not in broker_service(PROJECT / "compose.yaml")


def hostops_override(layout: Layout, vaultkeeper_grants: str = "secrets.get:\n  - {vault: vault-example}\n") -> Path:
    """An override folder of a deployment project with the grants files of a host with hostops."""
    folder = layout.base / "deployment" / "svc"
    folder.mkdir(parents=True)
    (folder / "compose.override.yaml").write_text("services: {}\n")
    (folder / "hostops-grants.override.yaml").write_text(
        "containers.list: {}\ncontainers.watch:\n  - {container: opencode}\n# config ${HOST_CONFIG_HOME}\n")
    (folder / "maya-creds-vaultkeeper-daemon-grants.override.yaml").write_text(vaultkeeper_grants)
    return folder / "compose.override.yaml"


def test_grants_files_of_the_override_folder_go_to_the_deploy_folder(layout: Layout) -> None:
    override = hostops_override(layout)
    result = layout.run("--override", str(override))
    assert result.returncode == 0, result.stderr
    hostops = layout.deploy_dir / "hostops-grants.override.yaml"
    assert hostops.read_text() == ("containers.list: {}\ncontainers.watch:\n  - {container: opencode}\n"
                                   f"# config {layout.home / '.config'}\n")
    vaultkeeper = layout.deploy_dir / "maya-creds-vaultkeeper-daemon-grants.override.yaml"
    assert vaultkeeper.read_text() == "secrets.get:\n  - {vault: vault-example}\n"
    assert (hostops.stat().st_mode & 0o777, vaultkeeper.stat().st_mode & 0o777) == (0o644, 0o644)
    assert not (layout.deploy_dir / "hostops-grants.yaml").exists()


def test_grants_file_of_the_project_goes_to_the_deploy_folder(layout: Layout) -> None:
    (layout.project / "hostops-grants.yaml").write_text("containers.list: {}\n")
    result = layout.run()
    assert result.returncode == 0, result.stderr
    assert (layout.deploy_dir / "hostops-grants.yaml").read_text() == "containers.list: {}\n"


def test_attestation_of_the_bundle_goes_to_the_deploy_folder(layout: Layout) -> None:
    (layout.project / "image-signature.json").write_text("{}\n")
    assert layout.run().returncode == 0
    target = layout.deploy_dir / "image-signature.json"
    assert target.read_text() == "{}\n" and target.stat().st_mode & 0o777 == 0o644
    (layout.project / "image-signature.json").unlink()
    assert layout.run().returncode == 0
    assert not target.exists()                                               # the attestation of another image


def test_grants_files_of_the_project_name_the_repository_of_the_image() -> None:
    for daemon in ("hostops", "maya-creds-vaultkeeper-daemon"):
        assert load_yaml(PROJECT / f"{daemon}-grants.yaml") == {"image.repository": "npstash/gustav_agent_broker"}


def test_old_grants_files_go_away_without_a_source(layout: Layout) -> None:
    layout.deploy_dir.mkdir(parents=True)
    (layout.deploy_dir / "hostops-grants.override.yaml").write_text("old")
    result = layout.run()
    assert result.returncode == 0, result.stderr
    assert not (layout.deploy_dir / "hostops-grants.override.yaml").exists()


def test_grants_file_with_a_name_without_a_value_stops(layout: Layout) -> None:
    override = hostops_override(layout, "secrets.get: []\n# ${NO_SUCH_NAME}\n")
    result = layout.run("--dry-run", "--override", str(override))
    assert result.returncode != 0 and "NO_SUCH_NAME" in result.stderr


def test_missing_service_user_stops(layout: Layout) -> None:
    override = hostops_override(layout)
    (override.parent / "config").mkdir()
    (override.parent / "config" / "service.env").write_text("SERVICE_USER=no_such_user_x\n")
    result = layout.run("--dry-run", "--override", str(override))
    assert result.returncode != 0 and "the service user no_such_user_x does not exist" in result.stderr
    (override.parent / "config" / "service.env").write_text("SERVICE_USER=Bad User\n")
    result = layout.run("--dry-run", "--override", str(override))
    assert result.returncode != 0 and "not a valid user name" in result.stderr
