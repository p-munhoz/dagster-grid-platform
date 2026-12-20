import json
from datetime import date, timedelta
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
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource
from grid_platform.settings import paris_day_utc_window


def _day_payload(
    start_date: date,
    end_date: date,
    base_price: float = 100.0,
) -> str:
    start_utc, _ = paris_day_utc_window(start_date)
    _, end_utc = paris_day_utc_window(end_date)
    unix_seconds: list[int] = []
    prices: list[float] = []
    ts = int(start_utc.timestamp())
    end_ts = int(end_utc.timestamp())
    idx = 0
    while ts < end_ts:
        unix_seconds.append(ts)
        prices.append(round(base_price + idx * 0.1, 2))
        ts += 900
        idx += 1
    return json.dumps(
        {
            "license_info": "CC BY 4.0 (test fixture)",
            "unix_seconds": unix_seconds,
            "price": prices,
            "unit": "EUR / MWh",
            "deprecated": False,
        }
    )


def test_dst_transitions_produce_92_and_100_intervals(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))

    def _handler(request: httpx.Request) -> httpx.Response:
        start_d = date.fromisoformat(request.url.params["start"])
        end_d = date.fromisoformat(request.url.params["end"])
        return httpx.Response(200, text=_day_payload(start_d, end_d))

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    http_audit = _MockHttpAudit(storage=storage)
    resources = {
        "storage": storage,
        "warehouse": warehouse,
        "energy_charts": EnergyChartsClientResource(http_audit=http_audit),
    }
    assets = [landing_energy_charts_spot_prices, raw_energy_charts_spot_prices]

    assert dg.materialize(assets, resources=resources, partition_key="FR|2026-03-29").success
    assert dg.materialize(assets, resources=resources, partition_key="FR|2026-10-25").success

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        counts = dict(
            con.execute(
                """
                SELECT CAST(delivery_date AS VARCHAR), COUNT(*)
                FROM raw.energy_charts_spot_prices
                GROUP BY delivery_date
                ORDER BY delivery_date
                """
            ).fetchall()
        )

    assert counts == {"2026-03-29": 92, "2026-10-25": 100}


def test_single_run_backfill_fetches_chunk_in_one_call_and_newer_single_day_overrides(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    calls: list[tuple[str, str, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        bzn = request.url.params["bzn"]
        start_s = request.url.params["start"]
        end_s = request.url.params["end"]
        calls.append((bzn, start_s, end_s))
        base_price = 200.0 if start_s == end_s else 100.0
        return httpx.Response(
            200,
            text=_day_payload(date.fromisoformat(start_s), date.fromisoformat(end_s), base_price),
        )

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    http_audit = _MockHttpAudit(storage=storage)
    resources = {
        "storage": storage,
        "warehouse": warehouse,
        "energy_charts": EnergyChartsClientResource(http_audit=http_audit),
    }
    assets = [landing_energy_charts_spot_prices, raw_energy_charts_spot_prices]

    backfill_result = dg.materialize(
        assets,
        resources=resources,
        tags={
            "dagster/asset_partition_range_start": "FR|2026-10-24",
            "dagster/asset_partition_range_end": "FR|2026-10-26",
        },
    )
    assert backfill_result.success
    assert calls == [("FR", "2026-10-24", "2026-10-26")]

    # Re-run a single day afterward and confirm the newer single-day landing file wins.
    rerun = dg.materialize(assets, resources=resources, partition_key="FR|2026-10-25")
    assert rerun.success
    assert calls[-1] == ("FR", "2026-10-25", "2026-10-25")

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        rows = con.execute(
            """
            SELECT CAST(delivery_date AS VARCHAR), COUNT(*), MIN(price_eur_mwh)
            FROM raw.energy_charts_spot_prices
            GROUP BY delivery_date
            ORDER BY delivery_date
            """
        ).fetchall()

    assert rows == [
        ("2026-10-24", 96, 100.0),
        ("2026-10-25", 100, 200.0),
        ("2026-10-26", 96, 119.6),
    ]


def test_energy_charts_retries_429_with_backoff(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    attempts = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(429, headers={"Retry-After": "0"})
        target = date(2026, 12, 6)
        return httpx.Response(200, text=_day_payload(target, target))

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    http_audit = _MockHttpAudit(storage=storage)
    client = EnergyChartsClientResource(
        http_audit=http_audit, max_retries=3, retry_backoff_seconds=0.01
    )

    body = client.fetch_spot_prices_raw(
        bidding_zone="FR",
        start_date="2026-12-06",
        end_date=(date(2026, 12, 6) + timedelta(days=0)).isoformat(),
        run_id="r429",
        job_name="test",
    )
    assert attempts == 3
    assert len(json.loads(body)["unix_seconds"]) == 96
