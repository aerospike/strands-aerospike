"""Shared fixtures for the top-level tests that use the legacy client.

These tests need a dedicated Aerospike server (see ``scripts/start_aerospike_ce.sh``).
Tests in subdirectories do not use this suite's connection or truncation fixtures.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import aerospike
import pytest
from aerospike import exception as aerospike_exception

_TEST_HOSTS = [("127.0.0.1", 3000)]
_TEST_NAMESPACE = "test"
_LEGACY_TEST_DIR = Path(__file__).parent


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Retain the integration mark for the legacy top-level suite."""
    for item in items:
        if item.path.parent == _LEGACY_TEST_DIR:
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session")
def client() -> Iterator[aerospike.Client]:
    """A connected Aerospike client, or a session-wide skip if unreachable."""
    try:
        connected = aerospike.client({"hosts": _TEST_HOSTS}).connect()
    except aerospike_exception.ClientError as error:
        pytest.skip(f"Aerospike server not reachable at {_TEST_HOSTS}: {error}")
        return
    yield connected
    connected.close()


@pytest.fixture
def namespace() -> str:
    """The Aerospike namespace configured in the test server (see the docker script)."""
    return _TEST_NAMESPACE


@pytest.fixture(autouse=True)
def _truncate_sets(request: pytest.FixtureRequest) -> Iterator[None]:
    """After a top-level test, truncate the sets written by the legacy suite."""
    if request.node.path.parent != _LEGACY_TEST_DIR:
        yield
        return
    client = request.getfixturevalue("client")
    yield
    for set_name in (
        "strands_storage",
        "strands_storage_chunks",
        "strands_memory",
        "strands_sessions",
    ):
        try:
            client.truncate(_TEST_NAMESPACE, set_name, 0)
        except aerospike_exception.AerospikeError:
            pass
