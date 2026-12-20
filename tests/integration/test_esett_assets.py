import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import dagster as dg
import duckdb
import httpx
import pytest

from grid_platform.assets.esett import (
    landing_esett_imbalance_prices,
    landing_esett_production_volumes,
    raw_esett_imbalance_prices,
    raw_esett_production_volumes,
)
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource
from grid_platform.schedules import esett_volumes_lagged_schedule
from grid_platform.settings import PARIS_TZ, paris_day_utc_window

MBA_OPTIONS_FIXTURE = [
    {
        "country": "Denmark",
        "countryCode": "DK",
        "mbas": [{"code": "10YDK-1--------W", "name": "DK1"}],
    },
    {
        "country": "Finland",
        "countryCode": "FI",
        "mbas": [{"code": "10YFI_1________U", "name": "FI"}],
    },
]


def _build_exp14_records(delivery_date: date, mba: str = "FI") -> list[dict]:
    start_utc, end_utc = paris_day_utc_window(delivery_date)
    records = []
    current = start_utc
    idx = 0
    while current < end_utc:
        records.append(
            {
                "timestamp": current.astimezone(PARIS_TZ).strftime("%Y-%m-%dT%H:%M:%S"),
                "timestampUTC": current.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "mba": mba,
                "imblSalesPrice": round(10.0 + idx * 0.25, 2),
                "imblPurchasePrice": round(10.0 + idx * 0.25, 2),
                "upRegPrice": 40.0,
                "downRegPrice": 12.0,
                "mainDirRegPowerPerMBA": -1.0,
                "imblSpotDifferencePrice": -5.0,
                "upRegPriceFrrA": 18.0,
                "downRegPriceFrrA": 6.0,
                "valueOfAvoidedActivation": None,
                "incentivisingComponent": None,
            }
        )
        current += timedelta(minutes=15)
        idx += 1
    # Include an extra trailing interval from next day to verify strict [start, end) slicing.
    records.append({**records[0], "timestampUTC": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ")})
    return records


def _build_exp16_records(delivery_date: date, mba: str = "FI") -> list[dict]:
    start_utc, end_utc = paris_day_utc_window(delivery_date)
    records = []
    current = start_utc
    while current < end_utc:
        records.append(
            {
                "timestamp": current.astimezone(PARIS_TZ).strftime("%Y-%m-%dT%H:%M:%S"),
                "timestampUTC": current.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "mba": mba,
                "bio": 120.0,
                "hydro": 1100.0,
                "nuclear": 2800.0,
                "other": 90.0,
                "solar": 5.0,
                "thermal": 350.0,
                "wind": 1650.0,
                "windOffshore": None,
                "total": 6115.0,
            }
        )
        current += timedelta(minutes=15)
    return records


def _esett_mock_handler(request: httpx.Request) -> httpx.Response:
    if request.url.path in ("/EXP14/MBAOptions", "/EXP16/MBAOptions"):
        return httpx.Response(200, json=MBA_OPTIONS_FIXTURE)
    if request.url.path == "/EXP14/Prices":
        assert request.url.params["mba"] == "10YFI_1________U"
        return httpx.Response(200, text=json.dumps(_build_exp14_records(date(2026, 10, 25))))
    if request.url.path == "/EXP16/Volumes":
        assert request.url.params["mba"] == "10YFI_1________U"
        return httpx.Response(200, text=json.dumps(_build_exp16_records(date(2026, 11, 23))))
    return httpx.Response(404)


class _ESettMockHttpAudit(HttpAuditResource):
    def create_base_transport(self) -> httpx.BaseTransport:
        return httpx.MockTransport(_esett_mock_handler)


def test_esett_exp14_autumn_dst_produces_100_rows_idempotently(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    esett = ESettClientResource(http_audit=_ESettMockHttpAudit(storage=storage))

    assets = [landing_esett_imbalance_prices, raw_esett_imbalance_prices]
    resources = {"storage": storage, "warehouse": warehouse, "esett": esett}

    assert dg.materialize(assets, resources=resources, partition_key="2026-10-25|FI").success
    assert dg.materialize(assets, resources=resources, partition_key="2026-10-25|FI").success

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        count = con.execute(
            "SELECT COUNT(*) FROM raw.esett_imbalance_prices WHERE mba = 'FI'"
        ).fetchone()[0]
    assert count == 100


def test_esett_exp16_production_volumes_loads_raw_table(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    esett = ESettClientResource(http_audit=_ESettMockHttpAudit(storage=storage))

    assets = [landing_esett_production_volumes, raw_esett_production_volumes]
    resources = {"storage": storage, "warehouse": warehouse, "esett": esett}

    assert dg.materialize(assets, resources=resources, partition_key="2026-11-23|FI").success

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        row = con.execute(
            """
            SELECT COUNT(*), AVG(wind), AVG(total)
            FROM raw.esett_production_volumes
            WHERE mba = 'FI' AND delivery_date = DATE '2026-11-23'
            """
        ).fetchone()
    assert row == (96, 1650.0, 6115.0)


def test_esett_exp14_and_exp16_preserve_good_rows_on_empty_and_truncated_responses(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))

    exp14_full = _build_exp14_records(date(2026, 10, 25))
    exp14_payloads = iter([json.dumps(exp14_full), "[]", json.dumps(exp14_full[:1])])

    exp16_full = _build_exp16_records(date(2026, 11, 23))
    exp16_payloads = iter([json.dumps(exp16_full), "[]", json.dumps(exp16_full[:1])])

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path in ("/EXP14/MBAOptions", "/EXP16/MBAOptions"):
            return httpx.Response(200, json=MBA_OPTIONS_FIXTURE)
        if request.url.path == "/EXP14/Prices":
            return httpx.Response(200, text=next(exp14_payloads))
        if request.url.path == "/EXP16/Volumes":
            return httpx.Response(200, text=next(exp16_payloads))
        return httpx.Response(404)

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    esett = ESettClientResource(http_audit=_MockHttpAudit(storage=storage))
    resources = {"storage": storage, "warehouse": warehouse, "esett": esett}

    exp14_assets = [landing_esett_imbalance_prices, raw_esett_imbalance_prices]
    assert dg.materialize(exp14_assets, resources=resources, partition_key="2026-10-25|FI").success
    for _ in range(2):  # Empty then truncated single-record response
        failed = dg.materialize(
            exp14_assets,
            resources=resources,
            partition_key="2026-10-25|FI",
            raise_on_error=False,
        )
        assert not failed.success
        assert any(
            e.check_name == "esett_imbalance_prices_expected_interval_count" and not e.passed
            for e in failed.get_asset_check_evaluations()
        )

    exp16_assets = [landing_esett_production_volumes, raw_esett_production_volumes]
    assert dg.materialize(exp16_assets, resources=resources, partition_key="2026-11-23|FI").success
    for _ in range(2):  # Empty then truncated single-record response
        failed = dg.materialize(
            exp16_assets,
            resources=resources,
            partition_key="2026-11-23|FI",
            raise_on_error=False,
        )
        assert not failed.success
        assert any(
            e.check_name == "esett_production_volumes_expected_interval_count" and not e.passed
            for e in failed.get_asset_check_evaluations()
        )

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        exp14_rows = con.execute(
            "SELECT COUNT(*) FROM raw.esett_imbalance_prices WHERE mba = 'FI'"
        ).fetchone()[0]
        exp16_rows = con.execute(
            "SELECT COUNT(*) FROM raw.esett_production_volumes WHERE mba = 'FI'"
        ).fetchone()[0]
    assert exp14_rows == 100
    assert exp16_rows == 96


def test_esett_exp16_empty_response_is_not_marked_materialized_and_schedule_retries(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))

    def _empty_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/EXP16/MBAOptions":
            return httpx.Response(200, json=MBA_OPTIONS_FIXTURE)
        if request.url.path == "/EXP16/Volumes":
            return httpx.Response(200, text="[]")
        return httpx.Response(404)

    class _EmptyHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_empty_handler)

    esett = ESettClientResource(http_audit=_EmptyHttpAudit(storage=storage))
    resources = {"storage": storage, "warehouse": warehouse, "esett": esett}

    with dg.instance_for_test() as instance:
        res = dg.materialize(
            [landing_esett_production_volumes, raw_esett_production_volumes],
            resources=resources,
            partition_key="2026-11-23|FI",
            instance=instance,
            raise_on_error=False,
        )
        assert not res.success
        assert instance.get_materialized_partitions(raw_esett_production_volumes.key) == set()
        assert any(
            e.check_name == "esett_production_volumes_expected_interval_count" and not e.passed
            for e in res.get_asset_check_evaluations()
        )

        # Next morning tick: schedule still requests 2026-11-23|FI because warehouse has no rows.
        tick = datetime(2026, 12, 7, 7, 30, tzinfo=PARIS_TZ)
        with dg.build_schedule_context(
            scheduled_execution_time=tick, instance=instance, resources={"warehouse": warehouse}
        ) as ctx:
            reqs = esett_volumes_lagged_schedule(ctx)
        assert "2026-11-23|FI" in {str(r.partition_key) for r in reqs}


def test_real_esett_client_unknown_mba_fails_loudly(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    esett = ESettClientResource(http_audit=_ESettMockHttpAudit(storage=storage))

    with pytest.raises(ValueError, match="Unknown eSett MBA 'ZZ'"):
        esett.fetch_imbalance_prices_raw(
            mba_name="ZZ",
            start_utc=datetime(2026, 11, 30, 23, 0, tzinfo=UTC),
            end_utc=datetime(2026, 12, 1, 23, 0, tzinfo=UTC),
            run_id="r1",
            job_name="j1",
        )
