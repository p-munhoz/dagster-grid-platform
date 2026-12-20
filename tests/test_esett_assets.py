import json
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import duckdb
import httpx
import pytest

from grid_platform.assets.esett import (
    landing_esett_imbalance_prices,
    raw_esett_imbalance_prices,
)
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.scope import RunScopeResource
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource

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


def _esett_prices_text() -> str:
    records = [
        {
            "timestamp": "2026-12-01T00:00:00",
            "timestampUTC": "2026-11-30T23:00:00Z",
            "mba": "FI",
            "imblSalesPrice": 15.63,
            "imblPurchasePrice": 15.63,
            "upRegPrice": 50.0,
            "downRegPrice": 16.0,
            "mainDirRegPowerPerMBA": -1.0,
            "imblSpotDifferencePrice": -34.37,
            "upRegPriceFrrA": 20.61,
            "downRegPriceFrrA": 7.11,
            "valueOfAvoidedActivation": None,
            "incentivisingComponent": None,
        },
        {
            "timestamp": "2026-12-01T00:15:00",
            "timestampUTC": "2026-11-30T23:15:00Z",
            "mba": "FI",
            "imblSalesPrice": 11.03,
            "imblPurchasePrice": 11.03,
            "upRegPrice": 11.0,
            "downRegPrice": 11.0,
            "mainDirRegPowerPerMBA": 1.0,
            "imblSpotDifferencePrice": -38.96,
            "upRegPriceFrrA": 23.52,
            "downRegPriceFrrA": 29.62,
            "valueOfAvoidedActivation": None,
            "incentivisingComponent": None,
        },
        {
            "timestamp": "2026-12-02T00:00:00",
            "timestampUTC": "2026-12-01T23:00:00Z",
            "mba": "FI",
            "imblSalesPrice": 99.99,
            "imblPurchasePrice": 99.99,
            "upRegPrice": 99.99,
            "downRegPrice": 99.99,
            "mainDirRegPowerPerMBA": 0.0,
            "imblSpotDifferencePrice": 0.0,
            "upRegPriceFrrA": 0.0,
            "downRegPriceFrrA": 0.0,
            "valueOfAvoidedActivation": None,
            "incentivisingComponent": None,
        },
    ]
    return json.dumps(records)


def _esett_mock_handler(request: httpx.Request) -> httpx.Response:
    if request.url.path == "/EXP14/MBAOptions":
        return httpx.Response(200, json=MBA_OPTIONS_FIXTURE)
    if request.url.path == "/EXP14/Prices":
        assert request.url.params["mba"] == "10YFI_1________U"
        assert request.url.params["start"] == "2026-11-30T23:00:00.000Z"
        assert request.url.params["end"] == "2026-12-01T23:00:00.000Z"
        return httpx.Response(200, text=_esett_prices_text())
    return httpx.Response(404)


class _ESettMockHttpAudit(HttpAuditResource):
    def create_base_transport(self) -> httpx.BaseTransport:
        return httpx.MockTransport(_esett_mock_handler)


def test_real_esett_client_resolves_eic_aligns_paris_day_and_loads_all_columns(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    http_audit = _ESettMockHttpAudit(storage=storage)
    real_esett = ESettClientResource(http_audit=http_audit)

    assets = [landing_esett_imbalance_prices, raw_esett_imbalance_prices]
    resources = {
        "run_scope": RunScopeResource(delivery_date="2026-12-01", esett_mba="FI"),
        "storage": storage,
        "warehouse": warehouse,
        "esett": real_esett,
    }

    assert dg.materialize(assets, resources=resources).success
    assert dg.materialize(assets, resources=resources).success

    audit_files = sorted((tmp_path / "http_audit").rglob("*.jsonl"))
    assert len(audit_files) == 2
    first_session = [
        json.loads(line) for line in audit_files[0].read_text(encoding="utf-8").splitlines() if line
    ]
    assert [entry["status_code"] for entry in first_session] == [200, 200]

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        rows = con.execute(
            """
            SELECT
                mba,
                delivery_date,
                imbl_sales_price,
                main_dir_reg_power_per_mba,
                imbl_spot_difference_price,
                value_of_avoided_activation
            FROM raw.esett_imbalance_prices
            ORDER BY timestamp_utc
            """
        ).fetchall()

    assert len(rows) == 2
    assert str(rows[0][1]) == "2026-12-01"
    assert rows[0] == ("FI", rows[0][1], 15.63, -1.0, -34.37, None)
    assert rows[1] == ("FI", rows[1][1], 11.03, 1.0, -38.96, None)


def test_real_esett_client_unknown_mba_fails_loudly(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    http_audit = _ESettMockHttpAudit(storage=storage)
    real_esett = ESettClientResource(http_audit=http_audit)

    with pytest.raises(ValueError, match="Unknown eSett MBA 'ZZ'"):
        real_esett.fetch_imbalance_prices_raw(
            mba_name="ZZ",
            start_utc=datetime(2026, 11, 30, 23, 0, tzinfo=UTC),
            end_utc=datetime(2026, 12, 1, 23, 0, tzinfo=UTC),
            run_id="r1",
            job_name="j1",
        )
