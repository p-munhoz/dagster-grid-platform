import json
from pathlib import Path

import dagster as dg
import duckdb
import httpx

from grid_platform.assets.energy_charts import (
    landing_energy_charts_spot_prices,
    raw_energy_charts_spot_prices,
)
from grid_platform.resources.energy_charts import EnergyChartsClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.scope import RunScopeResource
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource


def _raw_payload_text(first_price: float) -> str:
    base_ts = 1796079600
    payload = {
        "license_info": "CC BY 4.0 (test fixture)",
        "unix_seconds": [base_ts + i * 900 for i in range(4)],
        "price": [first_price, 118.0, None, -5.25],
        "unit": "EUR / MWh",
        "deprecated": False,
    }
    return json.dumps(payload, separators=(",", ":")) + "\n"


def test_real_energy_charts_client_preserves_revisions_and_is_idempotent(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    rev1, rev2 = _raw_payload_text(120.5), _raw_payload_text(125.0)
    revisions = iter([rev1, rev2])

    def _handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/price"
        assert request.url.params["bzn"] == "FR"
        return httpx.Response(200, text=next(revisions))

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    http_audit = _MockHttpAudit(storage=storage)
    real_client = EnergyChartsClientResource(http_audit=http_audit)

    assets = [landing_energy_charts_spot_prices, raw_energy_charts_spot_prices]
    resources = {
        "run_scope": RunScopeResource(delivery_date="2026-12-01", energy_charts_bzn="FR"),
        "storage": storage,
        "warehouse": warehouse,
        "energy_charts": real_client,
    }

    assert dg.materialize(assets, resources=resources).success
    assert dg.materialize(assets, resources=resources).success

    landing_dir = (
        tmp_path / "landing" / "energy_charts" / "spot_prices" / "bzn=FR" / "date=2026-12-01"
    )
    landing_files = sorted(landing_dir.glob("*.json"))
    assert len(landing_files) == 2
    assert landing_files[0].read_text(encoding="utf-8") == rev1
    assert landing_files[1].read_text(encoding="utf-8") == rev2

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        rows = con.execute(
            """
            SELECT bidding_zone, delivery_date, price_eur_mwh, resolution_minutes
            FROM raw.energy_charts_spot_prices
            ORDER BY timestamp_utc
            """
        ).fetchall()

    assert len(rows) == 4
    assert rows[0] == ("FR", rows[0][1], 125.0, 15)
    assert str(rows[0][1]) == "2026-12-01"
    assert rows[2][2] is None
    assert rows[3][2] == -5.25


def test_run_scope_defaults_from_dagster_run_timestamp(monkeypatch) -> None:
    from datetime import UTC, datetime, timedelta

    from grid_platform.settings import PARIS_TZ

    monkeypatch.delenv("GRID_TARGET_DATE", raising=False)
    resolved: list[object] = []

    @dg.asset
    def _probe(context: dg.AssetExecutionContext, run_scope: RunScopeResource) -> None:
        resolved.append(run_scope.resolve_delivery_date(context))

    with dg.instance_for_test() as instance:
        assert dg.materialize(
            [_probe], resources={"run_scope": RunScopeResource()}, instance=instance
        ).success

    expected_yesterday = (datetime.now(UTC).astimezone(PARIS_TZ) - timedelta(days=1)).date()
    assert resolved == [expected_yesterday]
