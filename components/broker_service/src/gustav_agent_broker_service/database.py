"""The database of the broker service: one connection to PostgreSQL, and the numbered schema updates.

``open`` waits for the database and applies each schema update that the database does not have. Later, each call
of ``transaction`` checks the connection and connects again if it is broken.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import LiteralString

import psycopg
from psycopg.rows import TupleRow

from . import logs
from .errors import DatabaseUnavailableError

log = logs.get("database")

type Connection = psycopg.AsyncConnection[TupleRow]

CONNECT_TIMEOUT_S = 5       # DATABASE_CONNECT_TIMEOUT: whole seconds, as libpq needs
RETRY_INTERVAL_S = 2.0      # DATABASE_RETRY_INTERVAL: the wait between two tries at the start
# The key of the advisory lock: only one process at a time applies schema updates.
UPDATE_LOCK = 7_301_001


@dataclass(frozen=True)
class DatabaseLogin:
    """The address of the database and the login of the service."""
    host: str
    port: int
    name: str
    role: str
    password: str = field(repr=False)


class Database:
    """One connection to PostgreSQL. ``updates`` are the schema updates in order; the first one has the number 1."""

    def __init__(self, login: DatabaseLogin, updates: Sequence[LiteralString], retry_interval: float = RETRY_INTERVAL_S):
        self._login = login
        self._updates = tuple(updates)
        self._retry_interval = retry_interval
        self._connection: Connection | None = None
        # One transaction at a time uses the connection.
        self._lock = asyncio.Lock()

    async def open(self) -> None:
        """Wait for the database, then apply the schema updates."""
        reported = ""
        while True:
            try:
                await self._update_schema()
                break
            except DatabaseUnavailableError as exc:
                if str(exc) != reported:
                    reported = str(exc)
                    log.warning("The start waits for the database: %s", exc)
                await asyncio.sleep(self._retry_interval)
        log.info("The database %s on %s:%s is ready", self._login.name, self._login.host, self._login.port)

    async def close(self) -> None:
        connection, self._connection = self._connection, None
        if connection is not None:
            await connection.close()

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Connection]:
        """One transaction. Raise DatabaseUnavailableError if the database does not answer."""
        async with self._lock:
            try:
                connection = await self._ready()
                async with connection.transaction():
                    yield connection
            except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                await self.close()
                raise DatabaseUnavailableError(f"the database is not reachable: {_first_line(exc)}") from None

    async def _ready(self) -> Connection:
        """The open connection. Connect again if the connection is broken, e.g. after a restart of the database."""
        if self._connection is not None:
            try:
                await self._connection.execute("SELECT 1")
                return self._connection
            except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                log.info("The connection to the database is broken; the service connects again: %s", _first_line(exc))
                await self.close()
        login = self._login
        self._connection = await psycopg.AsyncConnection.connect(
            host=login.host, port=login.port, dbname=login.name, user=login.role, password=login.password,
            connect_timeout=CONNECT_TIMEOUT_S, autocommit=True, application_name="gustav_agent_broker")
        return self._connection

    async def _update_schema(self) -> None:
        async with self.transaction() as connection:
            await connection.execute("SELECT pg_advisory_xact_lock(%s)", (UPDATE_LOCK,))
            await connection.execute("CREATE TABLE IF NOT EXISTS schema_updates ("
                                     "number integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())")
            cursor = await connection.execute("SELECT coalesce(max(number), 0) FROM schema_updates")
            row = await cursor.fetchone()
            applied = int(row[0]) if row is not None else 0
            if applied > len(self._updates):
                raise SchemaTooNewError(f"the database has the schema update {applied}, and this version knows only "
                                        f"{len(self._updates)}")
            for number, update in enumerate(self._updates[applied:], start=applied + 1):
                await connection.execute(update)
                await connection.execute("INSERT INTO schema_updates (number) VALUES (%s)", (number,))
                log.info("Schema update %d applied", number)


class SchemaTooNewError(Exception):
    """A later version of the service changed the schema. This version does not start."""


def _first_line(exc: Exception) -> str:
    return (str(exc).strip().splitlines() or [type(exc).__name__])[0]
