"""The contract suite of the broker API against the real broker of the rig: the broker runs it against its own code."""
from __future__ import annotations

from pathlib import Path

from maya_auth import CredentialStore
from rig import PASSWORD, USERNAME, Rig, run

from gustaw_agent_broker_client.testing import BROKER_CASES, run_broker_contract


def test_broker_passes_the_contract(tmp_path: Path, store: CredentialStore) -> None:
    failed: dict[str, str] = {}

    async def test(rig: Rig) -> None:
        failed.update(await run_broker_contract(rig.url, username=USERNAME, password=PASSWORD, cert_file=rig.tls.cert,
                                                agent="claude"))

    run(test, tmp_path, store)
    assert failed == {}, failed
    assert len(BROKER_CASES) == 15
