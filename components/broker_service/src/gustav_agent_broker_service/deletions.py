"""The deletions of users, chats and sessions.

The broker stores each deletion before it asks the agent. It removes the entry when the agent confirms the deletion.
Until then it repeats the deletion, also after a restart. The database holds only these open deletions.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import LiteralString

from psycopg.rows import class_row

from gustav_agent_broker_client.jsontypes import JsonObject
from gustav_agent_broker_client.models import DeletionKind

from . import logs
from .database import Database
from .errors import AgentError, AgentUnavailableError, DatabaseUnavailableError, NotFoundError
from .router import Router

log = logs.get("deletions")

SCHEMA_UPDATES: tuple[LiteralString, ...] = (
    """
    CREATE TABLE deletions (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        agent text NOT NULL,
        kind text NOT NULL,
        target text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        attempts integer NOT NULL DEFAULT 0,
        last_error text,
        UNIQUE (agent, kind, target)
    )
    """,
)


@dataclass(frozen=True)
class Deletion:
    """One open deletion. ``target`` is the user ID, the chat ID or the session ID."""
    id: int
    agent: str
    kind: str
    target: str
    created_at: datetime
    attempts: int
    last_error: str | None

    def to_json(self) -> JsonObject:
        """The ``Deletion`` of the schema."""
        created = self.created_at.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        return {"id": self.id, "agent": self.agent, "kind": self.kind, "target": self.target, "created_at": created,
                "attempts": self.attempts, "last_error": self.last_error}


class DeletionStore:
    """The table ``deletions``."""

    def __init__(self, database: Database):
        self._database = database

    async def add(self, agent: str, kind: DeletionKind, target: str) -> Deletion:
        """Store a deletion. The same deletion again gives the stored one."""
        async with self._database.transaction() as connection, \
                connection.cursor(row_factory=class_row(Deletion)) as cursor:
            await cursor.execute(
                "INSERT INTO deletions (agent, kind, target) VALUES (%s, %s, %s) "
                "ON CONFLICT (agent, kind, target) DO UPDATE SET agent = excluded.agent "
                "RETURNING id, agent, kind, target, created_at, attempts, last_error", (agent, kind.value, target))
            stored = await cursor.fetchone()
        if stored is None:
            raise DatabaseUnavailableError("the database did not store the deletion")
        return stored

    async def open_deletions(self) -> list[Deletion]:
        """Each open deletion, the oldest first."""
        async with self._database.transaction() as connection, \
                connection.cursor(row_factory=class_row(Deletion)) as cursor:
            await cursor.execute("SELECT id, agent, kind, target, created_at, attempts, last_error "
                                 "FROM deletions ORDER BY id")
            return await cursor.fetchall()

    async def failed(self, deletion_id: int, error: str) -> None:
        """Count a try that the agent did not confirm."""
        async with self._database.transaction() as connection:
            await connection.execute("UPDATE deletions SET attempts = attempts + 1, last_error = %s WHERE id = %s",
                                     (error, deletion_id))

    async def remove(self, deletion_id: int) -> bool:
        """Remove an entry. False if the entry does not exist."""
        async with self._database.transaction() as connection:
            cursor = await connection.execute("DELETE FROM deletions WHERE id = %s", (deletion_id,))
            return cursor.rowcount > 0


@dataclass(frozen=True)
class _Job:
    """The repeat of one open deletion. ``first`` ends with the first try: None, or the refusal of the agent."""
    task: asyncio.Task[None]
    first: asyncio.Future[AgentError | None]
    wake: asyncio.Event


class Deleter:
    """Run each deletion until the agent confirms it.

    ``answer_wait`` is the longest wait of a delete call for the first try. The wait between two tries starts with
    ``retry_min`` and doubles up to ``retry_max``. ``session_deleted`` gets the agent and the ID of a deleted session.
    """

    def __init__(self, store: DeletionStore, router: Router, *, answer_wait: float, retry_min: float, retry_max: float,
                 session_deleted: Callable[[str, str], None]):
        self._store = store
        self._router = router
        self._answer_wait = answer_wait
        self._retry_min = retry_min
        self._retry_max = retry_max
        self._session_deleted = session_deleted
        self._jobs: dict[int, _Job] = {}

    async def start(self) -> None:
        """Continue each deletion that is open from before the start."""
        for deletion in await self._store.open_deletions():
            log.info("Deletion %d of the %s %s at %s continues", deletion.id, deletion.kind, deletion.target,
                     deletion.agent)
            self._start(deletion=deletion, new=False)

    async def close(self) -> None:
        """Stop each repeat. The entries stay in the database."""
        tasks = [job.task for job in self._jobs.values()]
        self._jobs.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def open_deletions(self) -> list[Deletion]:
        """Each open deletion, the oldest first."""
        return await self._store.open_deletions()

    async def drop(self, deletion_id: int) -> None:
        """Stop the repeat of a deletion and remove its entry. The data stays at the agent."""
        if not await self._store.remove(deletion_id):
            raise NotFoundError(f"no open deletion {deletion_id}")
        job = self._jobs.pop(deletion_id, None)
        if job is not None:
            job.task.cancel()
        log.warning("Deletion %d is dropped", deletion_id)

    async def delete(self, agent: str, kind: DeletionKind, target: str) -> Deletion | None:
        """Store a deletion and wait for its first try. Give None if the agent confirmed it, else the open deletion.

        Raise AgentError if the agent refuses the deletion of a chat or a session at the first try: then no entry stays.
        """
        deletion = await self._store.add(agent=agent, kind=kind, target=target)
        known = self._jobs.get(deletion.id)
        if known is not None:
            known.wake.set()        # the next try starts now
            return deletion
        job = self._start(deletion=deletion, new=True)
        # The wait does not cancel the job: the deletion continues, also if the client goes away.
        done, _ = await asyncio.wait({job.first}, timeout=self._answer_wait)
        if done:
            refusal = job.first.result()
            if refusal is not None:
                raise refusal
        return next((item for item in await self._store.open_deletions() if item.id == deletion.id), None)

    def _start(self, deletion: Deletion, new: bool) -> _Job:
        first: asyncio.Future[AgentError | None] = asyncio.get_running_loop().create_future()
        wake = asyncio.Event()
        task = asyncio.create_task(self._run(deletion=deletion, first=first, wake=wake, new=new))
        job = _Job(task=task, first=first, wake=wake)
        self._jobs[deletion.id] = job
        return job

    async def _run(self, deletion: Deletion, first: asyncio.Future[AgentError | None], wake: asyncio.Event,
                   new: bool) -> None:
        """Try the deletion until it ends. ``new``: the client waits for the first try, so the agent can refuse it."""
        wait = self._retry_min
        try:
            while True:
                wake.clear()
                refusal, error = await self._try(deletion=deletion)
                if not new and refusal is not None and refusal.status == 404:
                    refusal = None
                if error is None and (refusal is None or new):
                    try:
                        await self._store.remove(deletion.id)
                    except DatabaseUnavailableError as exc:
                        error = str(exc)        # the agent answers the next try with 404
                    else:
                        if refusal is None:
                            log.info("Deletion %d of the %s %s at %s is done", deletion.id, deletion.kind,
                                     deletion.target, deletion.agent)
                        if not first.done():
                            first.set_result(refusal)
                        return
                await self._note_failure(deletion=deletion, error=error or str(refusal))
                if not first.done():
                    first.set_result(None)
                new = False
                try:
                    async with asyncio.timeout(wait):
                        await wake.wait()
                except TimeoutError:
                    wait = min(wait * 2, self._retry_max)
        finally:
            if not first.done():
                first.set_result(None)
            self._jobs.pop(deletion.id, None)

    async def _note_failure(self, deletion: Deletion, error: str) -> None:
        log.warning("Deletion %d of the %s %s at %s is not done: %s", deletion.id, deletion.kind, deletion.target,
                    deletion.agent, error)
        try:
            await self._store.failed(deletion_id=deletion.id, error=error)
        except DatabaseUnavailableError as exc:
            log.warning("Deletion %d: the error is not stored: %s", deletion.id, exc)

    async def _try(self, deletion: Deletion) -> tuple[AgentError | None, str | None]:
        """One try. Give the refusal of the agent, or the error text. Both are None if the agent confirmed it.

        A chat or a session that does not exist is a refusal for a new deletion. For a repeat it is a confirmation:
        the try before can be done without its answer. An agent confirms the deletion of a user with no data, so
        each error answer to the deletion of a user is an error.
        """
        entry = self._router.get(deletion.agent)
        if entry is None:
            return None, f"the broker does not serve the agent {deletion.agent}"
        kind = DeletionKind(deletion.kind)
        try:
            match kind:
                case DeletionKind.USER:
                    await entry.provider.delete_user(user_id=deletion.target)
                case DeletionKind.CHAT:
                    await entry.provider.delete_chat(chat_id=deletion.target)
                case DeletionKind.SESSION:
                    await entry.provider.delete_session(deletion.target)
                    self._session_deleted(deletion.agent, deletion.target)
        except AgentError as exc:
            if kind is DeletionKind.USER:
                return None, str(exc)
            return exc, None
        except AgentUnavailableError as exc:
            return None, str(exc)
        except Exception as exc:  # noqa: BLE001 - an error of one try must not end the repeat
            log.exception("Deletion %d: the try failed", deletion.id)
            return None, f"{type(exc).__name__}: {exc}"
        return None, None
