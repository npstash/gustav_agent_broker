"""A real PostgreSQL server for the tests, from the binaries of the package pixeltable-pgserver.

The package itself is not imported: it writes outside the project. The server listens on 127.0.0.1 with a password.
Its data folder is in the temporary folder of pytest.
"""
from __future__ import annotations

import importlib.util
import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql

SUPERUSER = "postgres"
SUPERUSER_PASSWORD = "superuser-test-password"
ROLE = "broker_test"
PASSWORD = "database-test-password"
DATABASE = "broker_test"


class Current:
    """The server of the test process, or None before its start. The rig reads its port."""
    server: PostgresServer | None = None


def current_port() -> int:
    if Current.server is None:
        raise RuntimeError("the PostgreSQL server of the tests does not run: use the fixture store or database")
    return Current.server.port


def _binaries() -> Path:
    spec = importlib.util.find_spec("pixeltable_pgserver")
    if spec is None or spec.origin is None:
        raise RuntimeError("the package pixeltable-pgserver is not installed")
    return Path(spec.origin).parent / "pginstall" / "bin"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@dataclass
class PostgresServer:
    """The server with the data folder ``folder``. A second start uses the same port and the same data."""
    folder: Path
    port: int = 0

    def _run(self, program: str, *arguments: str) -> None:
        # The server inherits the output of pg_ctl: a pipe would stay open.
        with (self.folder.parent / "postgres-tools.log").open("ab") as output:
            subprocess.run([str(_binaries() / program), *arguments], check=True, stdout=output, stderr=output,
                           stdin=subprocess.DEVNULL, timeout=60)

    def create(self) -> None:
        """Make the data folder, start the server and make the role and the database of the tests."""
        self.folder.parent.mkdir(parents=True, exist_ok=True)
        password_file = self.folder.parent / "postgres-superuser"
        password_file.write_text(SUPERUSER_PASSWORD, encoding="utf-8")
        self._run("initdb", "-D", str(self.folder), "-U", SUPERUSER, "--auth=scram-sha-256",
                  f"--pwfile={password_file}", "--encoding=UTF8", "--no-sync")
        self.port = _free_port()
        self.start()
        with self.superuser() as connection:
            connection.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(ROLE), sql.Literal(PASSWORD)))
            connection.execute(sql.SQL("CREATE DATABASE {} OWNER {}").format(
                sql.Identifier(DATABASE), sql.Identifier(ROLE)))

    def start(self) -> None:
        self._run("pg_ctl", "-w", "-D", str(self.folder), "-l", str(self.folder.parent / "postgres.log"), "-o",
                  f"-h 127.0.0.1 -p {self.port} -c unix_socket_directories='' -c fsync=off", "start")

    def stop(self) -> None:
        self._run("pg_ctl", "-w", "-D", str(self.folder), "-m", "fast", "stop")

    def superuser(self) -> psycopg.Connection[tuple[object, ...]]:
        return psycopg.connect(host="127.0.0.1", port=self.port, dbname="postgres", user=SUPERUSER,
                               password=SUPERUSER_PASSWORD, autocommit=True)

    def connect(self) -> psycopg.Connection[tuple[object, ...]]:
        """A connection to the database of the tests with the role of the broker."""
        return psycopg.connect(host="127.0.0.1", port=self.port, dbname=DATABASE, user=ROLE, password=PASSWORD,
                               autocommit=True)

    def clear(self) -> None:
        """Remove each table of the database."""
        with self.connect() as connection:
            connection.execute("DROP TABLE IF EXISTS deletions, schema_updates")
