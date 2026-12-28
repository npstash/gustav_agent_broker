"""The database access: the schema updates and the wrong login."""
from __future__ import annotations

import asyncio

import postgres_server
import pytest
from postgres_server import PostgresServer

from gustav_agent_broker_service.database import Database, DatabaseLogin, SchemaTooNewError
from gustav_agent_broker_service.deletions import SCHEMA_UPDATES


def login(database: PostgresServer, password: str = postgres_server.PASSWORD) -> DatabaseLogin:
    return DatabaseLogin(host="127.0.0.1", port=database.port, name=postgres_server.DATABASE,
                         role=postgres_server.ROLE, password=password)


def updates(database: PostgresServer) -> list[tuple[object, ...]]:
    with database.connect() as connection:
        return connection.execute("SELECT number FROM schema_updates ORDER BY number").fetchall()


def test_each_schema_update_runs_one_time(database: PostgresServer) -> None:
    async def main() -> None:
        for more in ((), (), ("ALTER TABLE deletions ADD COLUMN extra text",)):
            opened = Database(login=login(database=database), updates=(*SCHEMA_UPDATES, *more))
            await opened.open()
            await opened.close()
    asyncio.run(main())
    assert updates(database=database) == [(1,), (2,)]


def test_failed_schema_update_changes_nothing(database: PostgresServer) -> None:
    async def main() -> None:
        opened = Database(login=login(database=database), updates=(*SCHEMA_UPDATES, "SELECT no_such_function()"))
        with pytest.raises(Exception, match="no_such_function"):
            await opened.open()
        await opened.close()
    asyncio.run(main())
    with database.connect() as connection:
        assert connection.execute("SELECT to_regclass('deletions')").fetchone() == (None,)


def test_schema_of_a_later_version_stops_the_start(database: PostgresServer) -> None:
    async def main() -> None:
        later = Database(login=login(database=database), updates=(*SCHEMA_UPDATES, "SELECT 1"))
        await later.open()
        await later.close()
        with pytest.raises(SchemaTooNewError):
            await Database(login=login(database=database), updates=SCHEMA_UPDATES).open()
    asyncio.run(main())


def test_wrong_password_waits_and_shows_no_password(database: PostgresServer, caplog: pytest.LogCaptureFixture) -> None:
    async def main() -> None:
        wrong = Database(login=login(database=database, password="wrong-test-password"), updates=SCHEMA_UPDATES,
                         retry_interval=0.05)
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5):
                await wrong.open()
        await wrong.close()
        assert "wrong-test-password" not in repr(login(database=database, password="wrong-test-password"))
    asyncio.run(main())
    assert "The start waits for the database" in caplog.text and "wrong-test-password" not in caplog.text
