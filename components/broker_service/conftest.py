"""Keep the temporary folders of pytest in the project. Give the credential store of the test process.

pytest makes --basetemp without its parent folder. .local_assets/ is gitignored, so a
new clone has no such folder. Make the parent folder before the first test.

maya-creds gives one store and one preload to each process. The fixture ``credential_store`` makes the fake store one time
and preloads each secret of the rig, as ``main`` does at the start of the service.
"""
from collections.abc import Iterator
from pathlib import Path

import pytest
from maya_creds import CredentialStore, CredentialStoreFactory
from postgres_server import Current, PostgresServer
from rig import CREDENTIALS, FAKE_SECRETS

from gustav_agent_broker_service import app

BASETEMP: Path = Path(__file__).resolve().parent / ".local_assets" / "pytest"


def pytest_configure(config: pytest.Config) -> None:
    if config.option.basetemp:
        return
    BASETEMP.parent.mkdir(parents=True, exist_ok=True)
    config.option.basetemp = str(BASETEMP)


@pytest.fixture(scope="session")
def credential_store() -> CredentialStore:
    made = CredentialStoreFactory.fake(secrets=FAKE_SECRETS)
    app.preload(made, CREDENTIALS)
    return made


@pytest.fixture(scope="session")
def postgres(tmp_path_factory: pytest.TempPathFactory) -> Iterator[PostgresServer]:
    """The PostgreSQL server of the test process."""
    server = PostgresServer(folder=tmp_path_factory.mktemp("postgres") / "data")
    server.create()
    Current.server = server
    yield server
    Current.server = None
    server.stop()


@pytest.fixture
def database(postgres: PostgresServer) -> PostgresServer:
    """The PostgreSQL server with an empty database."""
    postgres.clear()
    return postgres


@pytest.fixture
def store(credential_store: CredentialStore, database: PostgresServer) -> CredentialStore:
    """The credential store for a broker. Its database is empty."""
    return credential_store
