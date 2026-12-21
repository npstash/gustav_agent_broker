"""The contract suite of the broker API against the fake broker of the package testing: the fake is verified."""
from __future__ import annotations

import asyncio

from gustav_agent_broker_client.testing import (BROKER_CASES, PASSWORD, USERNAME, FakeBroker,
                                                run_broker_contract)


def test_fake_broker_passes_the_contract() -> None:
    async def scenario() -> dict[str, str]:
        broker = FakeBroker()
        await broker.start()
        try:
            return await run_broker_contract(broker.url, username=USERNAME, password=PASSWORD,
                                             agent="claude")
        finally:
            await broker.stop()

    failed = asyncio.run(scenario())
    assert failed == {}, failed
    assert len(BROKER_CASES) == 27


def test_contract_detects_a_broker_that_breaks_the_api() -> None:
    async def scenario() -> dict[str, str]:
        broker = FakeBroker()
        await broker.start()
        try:
            return await run_broker_contract(broker.url, username=USERNAME, password=PASSWORD + "-other", agent="claude")
        finally:
            await broker.stop()

    failed = asyncio.run(scenario())
    assert set(failed) == set(BROKER_CASES) - {"wrong_login"}
