"""The contract suite of the broker API against the real broker of the rig: the broker runs it against its own code."""
from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path

from docker_host import DockerHost
from fake_agent import FakeAgent
from fake_opencode import FakeOpencode
from maya_auth import CredentialStore
from rig import OPENCODE_PASSWORD, PASSWORD, USERNAME, Rig, engine, make_tls, run, settings_for

from gustaw_agent_broker_service.app import Broker
from gustaw_agent_broker_service.settings import AgentSettings
from gustaw_agent_broker_service.tls import server_context

from gustaw_agent_broker_client.testing import BROKER_CASES, run_broker_contract


def test_broker_passes_the_contract(tmp_path: Path, store: CredentialStore) -> None:
    failed: dict[str, str] = {}

    async def test(rig: Rig) -> None:
        failed.update(await run_broker_contract(rig.url, username=USERNAME, password=PASSWORD, cert_file=rig.tls.cert,
                                                agent="claude"))

    run(test, tmp_path, store)
    assert failed == {}, failed
    assert len(BROKER_CASES) == 27


# The provider opencode cannot see /clear: OpenCode makes no new chat that the provider knows of.
OPENCODE_SKIPS = frozenset({"clear_gives_a_new_chat"})


def test_broker_with_the_provider_opencode_passes_the_contract(tmp_path: Path, store: CredentialStore) -> None:
    async def scenario() -> dict[str, str]:
        tls = make_tls(tmp_path / "tls")
        fake = FakeOpencode(password=OPENCODE_PASSWORD)
        fake.busy_on_prompt = True          # a command runs until the interrupt, as with a real model
        await fake.start()
        conf = dataclasses.replace(
            settings_for(FakeAgent(), tls),
            agents=(AgentSettings("opencode", "opencode", fake.url, "opencode",
                                  workspace_root="/home/opencode/workspace"),))
        broker = Broker(conf, store, server_context(tls.cert, tls.key_pem, tmp_path / "scratch"),
                        docker=engine(host=DockerHost()))
        await broker.start()
        try:
            failed = await run_broker_contract(f"https://127.0.0.1:{broker.port}", username=USERNAME,
                                               password=PASSWORD, cert_file=tls.cert, agent="opencode",
                                               skip=OPENCODE_SKIPS)
            # The cases ran against OpenCode: chats in the folders of both users, prompts and changes of the chat.
            locations = [info.get("location") for info in fake.sessions.values()]
            folders = {str(place.get("directory")) for place in locations if isinstance(place, dict)}
            assert {"/home/opencode/workspace/contract/contract", "/home/opencode/workspace/contract/contract-second",
                    "/home/opencode/workspace/contract-other/contract"} <= folders, folders
            assert fake.prompts and len(fake.sessions) > 20
            return failed
        finally:
            await broker.stop()
            await fake.stop()

    failed = asyncio.run(scenario())
    assert failed == {}, failed
