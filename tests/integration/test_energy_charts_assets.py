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
    drop_last: int = 0,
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
    if drop_last > 0:
        unix_seconds = unix_seconds[:-drop_last]
        prices = prices[:-drop_last]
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


def test_energy_charts_blocking_check_preserves_prior_good_warehouse_rows(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    payloads = iter(
        [
            _day_payload(date(2026, 12, 6), date(2026, 12, 6), base_price=150.0),
            _day_payload(date(2026, 12, 6), date(2026, 12, 6), base_price=999.0, drop_last=6),
        ]
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=next(payloads))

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

    good_run = dg.materialize(assets, resources=resources, partition_key="FR|2026-12-06")
    assert good_run.success

    bad_run = dg.materialize(
        assets, resources=resources, partition_key="FR|2026-12-06", raise_on_error=False
    )
    check_evals = bad_run.get_asset_check_evaluations()
    interval_eval = next(
        e for e in check_evals if e.check_name == "energy_charts_expected_interval_count"
    )
    assert not interval_eval.passed

    # Prior valid rows remain completely untouched in DuckDB.
    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        row = con.execute(
            """
            SELECT COUNT(*), MIN(price_eur_mwh)
            FROM raw.energy_charts_spot_prices
            WHERE bidding_zone = 'FR' AND delivery_date = DATE '2026-12-06'
            """
        ).fetchone()
    assert row == (96, 150.0)


def test_blocking_check_rejects_shifted_timestamp_even_with_96_rows(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    good_payload = _day_payload(date(2026, 12, 6), date(2026, 12, 6), base_price=150.0)
    shifted_obj = json.loads(_day_payload(date(2026, 12, 6), date(2026, 12, 6), base_price=999.0))
    # Shift one timestamp by 60 seconds while keeping all 96 rows inside the Paris day.
    shifted_obj["unix_seconds"][10] += 60
    shifted_payload = json.dumps(shifted_obj)
    payloads = iter([good_payload, shifted_payload])

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=next(payloads))

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    resources = {
        "storage": storage,
        "warehouse": warehouse,
        "energy_charts": EnergyChartsClientResource(http_audit=_MockHttpAudit(storage=storage)),
    }
    assets = [landing_energy_charts_spot_prices, raw_energy_charts_spot_prices]

    assert dg.materialize(assets, resources=resources, partition_key="FR|2026-12-06").success
    bad_run = dg.materialize(
        assets, resources=resources, partition_key="FR|2026-12-06", raise_on_error=False
    )
    interval_eval = next(
        e
        for e in bad_run.get_asset_check_evaluations()
        if e.check_name == "energy_charts_expected_interval_count"
    )
    assert not interval_eval.passed

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        row = con.execute(
            "SELECT COUNT(*), MIN(price_eur_mwh) FROM raw.energy_charts_spot_prices"
        ).fetchone()
    assert row == (96, 150.0)


def test_blocking_check_rejects_every_other_interval_30min_payload_and_non_positive_grid(
    tmp_path: Path,
) -> None:
    import pytest

    from grid_platform.settings import expected_paris_utc_grid

    with pytest.raises(ValueError, match="positive"):
        expected_paris_utc_grid(date(2026, 12, 6), resolution_minutes=0)
    with pytest.raises(ValueError, match="positive"):
        expected_paris_utc_grid(date(2026, 12, 6), resolution_minutes=-15)

    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    good_payload = _day_payload(date(2026, 12, 6), date(2026, 12, 6), base_price=150.0)
    half_obj = json.loads(_day_payload(date(2026, 12, 6), date(2026, 12, 6), base_price=999.0))
    # Drop every other 15-min interval so payload looks like 48 intervals spaced 30 min apart.
    half_obj["unix_seconds"] = half_obj["unix_seconds"][::2]
    half_obj["price"] = half_obj["price"][::2]
    # Reorder the first two intervals of a complete 96-interval payload: resolution_minutes
    # must still persist the validated 15-minute contract, never -15.
    reordered_obj = json.loads(_day_payload(date(2026, 12, 6), date(2026, 12, 6), base_price=160.0))
    reordered_obj["unix_seconds"][0], reordered_obj["unix_seconds"][1] = (
        reordered_obj["unix_seconds"][1],
        reordered_obj["unix_seconds"][0],
    )
    reordered_obj["price"][0], reordered_obj["price"][1] = (
        reordered_obj["price"][1],
        reordered_obj["price"][0],
    )
    payloads = iter([good_payload, json.dumps(half_obj), json.dumps(reordered_obj)])

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=next(payloads))

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    resources = {
        "storage": storage,
        "warehouse": warehouse,
        "energy_charts": EnergyChartsClientResource(http_audit=_MockHttpAudit(storage=storage)),
    }
    assets = [landing_energy_charts_spot_prices, raw_energy_charts_spot_prices]

    assert dg.materialize(assets, resources=resources, partition_key="FR|2026-12-06").success
    bad_run = dg.materialize(
        assets, resources=resources, partition_key="FR|2026-12-06", raise_on_error=False
    )
    interval_eval = next(
        e
        for e in bad_run.get_asset_check_evaluations()
        if e.check_name == "energy_charts_expected_interval_count"
    )
    assert not interval_eval.passed

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        row = con.execute(
            "SELECT COUNT(*), MIN(price_eur_mwh) FROM raw.energy_charts_spot_prices"
        ).fetchone()
    assert row == (96, 150.0)

    reordered_run = dg.materialize(assets, resources=resources, partition_key="FR|2026-12-06")
    assert reordered_run.success
    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        reordered_row = con.execute(
            """
            SELECT COUNT(*), MIN(resolution_minutes), MAX(resolution_minutes)
            FROM raw.energy_charts_spot_prices
            """
        ).fetchone()
    assert reordered_row == (96, 15, 15)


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
