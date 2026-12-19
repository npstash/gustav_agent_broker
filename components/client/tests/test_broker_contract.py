"""The contract suite of the broker API against the fake broker of the package testing: the fake is verified."""
from __future__ import annotations

import asyncio
from pathlib import Path

from gustav_agent_broker_client.testing import (BROKER_CASES, PASSWORD, USERNAME, FakeBroker, make_tls_files,
                                                run_broker_contract)


def test_fake_broker_passes_the_contract(tmp_path: Path) -> None:
    tls = make_tls_files(tmp_path / "tls")

    async def scenario() -> dict[str, str]:
        broker = FakeBroker(tls)
        await broker.start()
        try:
            return await run_broker_contract(broker.url, username=USERNAME, password=PASSWORD, cert_file=tls.cert,
                                             agent="claude")
        finally:
            await broker.stop()

    failed = asyncio.run(scenario())
    assert failed == {}, failed
    assert len(BROKER_CASES) == 27


def test_contract_detects_a_broker_that_breaks_the_api(tmp_path: Path) -> None:
    tls = make_tls_files(tmp_path / "tls")

    async def scenario() -> dict[str, str]:
        broker = FakeBroker(tls)
        await broker.start()
        try:
            return await run_broker_contract(broker.url, username=USERNAME, password=PASSWORD + "-other",
                                             cert_file=tls.cert, agent="claude")
        finally:
            await broker.stop()

    failed = asyncio.run(scenario())
    assert set(failed) == set(BROKER_CASES) - {"wrong_login"}
