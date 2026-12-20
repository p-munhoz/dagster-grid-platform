from collections.abc import Callable, Iterator
from pathlib import Path

import dagster as dg
import httpx
import pytest

from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource


@pytest.fixture
def local_storage(tmp_path: Path) -> LocalStorageResource:
    return LocalStorageResource(base_dir=str(tmp_path))


@pytest.fixture
def duckdb_warehouse(tmp_path: Path) -> DuckDBWarehouseResource:
    return DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))


@pytest.fixture
def ephemeral_instance() -> Iterator[dg.DagsterInstance]:
    with dg.instance_for_test() as instance:
        yield instance


@pytest.fixture
def make_mock_http_audit(
    local_storage: LocalStorageResource,
) -> Callable[[Callable[[httpx.Request], httpx.Response]], HttpAuditResource]:
    """Build an HttpAuditResource backed by httpx.MockTransport for offline tests."""

    def _factory(handler: Callable[[httpx.Request], httpx.Response]) -> HttpAuditResource:
        class _MockHttpAudit(HttpAuditResource):
            def create_base_transport(self) -> httpx.BaseTransport:
                return httpx.MockTransport(handler)

        return _MockHttpAudit(storage=local_storage)

    return _factory
