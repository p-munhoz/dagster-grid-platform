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


def _build_exp14_day(delivery_date: date, mba: str = "FI") -> str:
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
    return json.dumps(records)


def _build_exp16_day(delivery_date: date, mba: str = "FI") -> str:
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
    return json.dumps(records)


def _esett_mock_handler(request: httpx.Request) -> httpx.Response:
    if request.url.path in ("/EXP14/MBAOptions", "/EXP16/MBAOptions"):
        return httpx.Response(200, json=MBA_OPTIONS_FIXTURE)
    if request.url.path == "/EXP14/Prices":
        assert request.url.params["mba"] == "10YFI_1________U"
        return httpx.Response(200, text=_build_exp14_day(date(2026, 10, 25)))
    if request.url.path == "/EXP16/Volumes":
        assert request.url.params["mba"] == "10YFI_1________U"
        return httpx.Response(200, text=_build_exp16_day(date(2026, 11, 23)))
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
