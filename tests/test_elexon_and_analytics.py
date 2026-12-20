import io
import json
import tracemalloc
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import dagster as dg
import duckdb
import httpx
import pandas as pd

from grid_platform.assets.analytics import sweden_temp_vs_generation_daily
from grid_platform.assets.elexon import (
    iter_elexon_fuelhh_chunks,
    landing_elexon_generation,
    raw_elexon_generation,
)
from grid_platform.assets.esett import (
    CREATE_ESETT_VOLUMES_SQL,
    ESETT_VOLUMES_COLUMNS,
    landing_esett_production_volumes,
    raw_esett_production_volumes,
)
from grid_platform.assets.open_meteo import (
    landing_open_meteo_weather,
    raw_open_meteo_weather,
)
from grid_platform.checks import (
    check_elexon_generation_no_duplicates,
    check_esett_volumes_core_columns_non_null,
)
from grid_platform.resources.elexon import ElexonClientResource
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.open_meteo import OpenMeteoClientResource
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource
from grid_platform.settings import (
    PARIS_TZ,
    expected_gb_settlement_periods,
    paris_day_utc_window,
)


def _build_elexon_xml(items: list[dict]) -> str:
    parts = ["<DatasetResponseOfAugmentedOutturnData><Data>"]
    for item in items:
        gen_tag = (
            f"<Generation>{item['generation']}</Generation>"
            if item["generation"] is not None
            else "<Generation/>"
        )
        parts.append(
            "<AugmentedOutturnData>"
            "<Dataset>FUELHH</Dataset>"
            f"<SettlementDate>{item['settlementDate']}</SettlementDate>"
            f"<SettlementPeriod>{item['settlementPeriod']}</SettlementPeriod>"
            f"<StartTime>{item['startTime']}</StartTime>"
            f"<FuelType>{item['fuelType']}</FuelType>"
            f"{gen_tag}"
            f"<PublishTime>{item['publishTime']}</PublishTime>"
            "</AugmentedOutturnData>"
        )
    parts.append("</Data></DatasetResponseOfAugmentedOutturnData>")
    return "".join(parts)


def _sample_elexon_day_items(
    settlement_date: str = "2026-12-06",
    null_first_wind: bool = False,
) -> list[dict]:
    day = date.fromisoformat(settlement_date)
    period_count = expected_gb_settlement_periods(day)
    base_dt = datetime(day.year, day.month, day.day, 0, 0, tzinfo=UTC)
    items: list[dict] = []
    for period in range(1, period_count + 1):
        start_iso = (base_dt + timedelta(minutes=30 * (period - 1))).strftime("%Y-%m-%dT%H:%M:%SZ")
        pub_iso = (base_dt + timedelta(minutes=30 * period)).strftime("%Y-%m-%dT%H:%M:%SZ")
        items.append(
            {
                "settlementDate": settlement_date,
                "settlementPeriod": period,
                "startTime": start_iso,
                "fuelType": "WIND",
                "generation": None if (null_first_wind and period == 1) else 14500.0,
                "publishTime": pub_iso,
            }
        )
        items.append(
            {
                "settlementDate": settlement_date,
                "settlementPeriod": period,
                "startTime": start_iso,
                "fuelType": "INTFR",
                "generation": -1448.0,
                "publishTime": pub_iso,
            }
        )
    return items


def _build_open_meteo_json(delivery_date: date, drop_last: int = 0) -> str:
    start_day = delivery_date - timedelta(days=1)
    times: list[str] = []
    temps: list[float] = []
    humidity: list[float] = []
    wind10: list[float] = []
    pressure: list[float] = []

    current = datetime(start_day.year, start_day.month, start_day.day, 0, 0, tzinfo=UTC)
    end_dt = datetime(
        delivery_date.year, delivery_date.month, delivery_date.day, 23, 0, tzinfo=UTC
    )
    idx = 0
    while current <= end_dt:
        # Open-Meteo omits trailing 'Z' even with timezone=UTC.
        times.append(current.strftime("%Y-%m-%dT%H:%M"))
        temps.append(round(2.0 - (idx % 6) * 0.4, 1))
        humidity.append(round(80.0 + (idx % 10), 1))
        wind10.append(round(14.0 + (idx % 8), 1))
        pressure.append(round(1010.0 + (idx % 5) * 0.5, 1))
        current += timedelta(hours=1)
        idx += 1

    if drop_last > 0:
        times = times[:-drop_last]
        temps = temps[:-drop_last]
        humidity = humidity[:-drop_last]
        wind10 = wind10[:-drop_last]
        pressure = pressure[:-drop_last]

    return json.dumps(
        {
            "latitude": 59.3293,
            "longitude": 18.0686,
            "hourly": {
                "time": times,
                "temperature_2m": temps,
                "relative_humidity_2m": humidity,
                "wind_speed_10m": wind10,
                "surface_pressure": pressure,
            },
        }
    )


def _build_exp16_se3_json(delivery_date: date) -> str:
    start_utc, end_utc = paris_day_utc_window(delivery_date)
    records = []
    current = start_utc
    idx = 0
    while current < end_utc:
        hour_idx = idx // 4
        total_mw = round(2300.0 + (hour_idx % 6) * 45.0, 1)
        records.append(
            {
                "timestamp": current.astimezone(PARIS_TZ).strftime("%Y-%m-%dT%H:%M:%S"),
                "timestampUTC": current.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "mba": "SE3",
                "bio": 120.0,
                "hydro": 800.0,
                "nuclear": 1100.0,
                "other": 50.0,
                "solar": 0.0,
                "thermal": 150.0,
                "wind": round(total_mw - 2220.0, 1),
                "windOffshore": None,
                "total": total_mw,
            }
        )
        current += timedelta(minutes=15)
        idx += 1
    return json.dumps(records)


def test_elexon_preserves_good_rows_on_empty_and_truncated_responses(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    full_day = _sample_elexon_day_items("2026-12-06")
    xml_responses = iter(
        [
            _build_elexon_xml(full_day),
            "<DatasetResponseOfAugmentedOutturnData><Data/></DatasetResponseOfAugmentedOutturnData>",
            _build_elexon_xml(full_day[:1]),  # Truncated single-record response
        ]
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=next(xml_responses))

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    elexon = ElexonClientResource(http_audit=_MockHttpAudit(storage=storage))
    assets = [landing_elexon_generation, raw_elexon_generation]
    resources = {"storage": storage, "warehouse": warehouse, "elexon": elexon}

    good_run = dg.materialize(assets, resources=resources, partition_key="2026-12-06")
    assert good_run.success

    # Empty response fails blocking contract and leaves all 96 good rows intact.
    empty_run = dg.materialize(
        assets, resources=resources, partition_key="2026-12-06", raise_on_error=False
    )
    assert not empty_run.success
    assert any(
        e.check_name == "elexon_generation_contract" and not e.passed
        for e in empty_run.get_asset_check_evaluations()
    )

    # Truncated single-record response ALSO fails blocking contract and keeps all 96 rows!
    truncated_run = dg.materialize(
        assets, resources=resources, partition_key="2026-12-06", raise_on_error=False
    )
    assert not truncated_run.success
    assert any(
        e.check_name == "elexon_generation_contract" and not e.passed
        for e in truncated_run.get_asset_check_evaluations()
    )

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        summary = con.execute(
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT settlement_period),
                MIN(generation_mw),
                MAX(generation_mw)
            FROM raw.elexon_generation
            WHERE settlement_date = DATE '2026-12-06'
            """
        ).fetchone()
    assert summary == (96, 48, -1448.0, 14500.0)

    # Standalone duplicate check passes on the preserved good table.
    dup_res = check_elexon_generation_no_duplicates(warehouse=warehouse)
    assert dup_res.passed


def test_elexon_clock_change_periods_and_null_mw_warning(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))

    def _handler(request: httpx.Request) -> httpx.Response:
        day = request.url.params["settlementDateFrom"]
        null_wind = day == "2026-10-25"
        return httpx.Response(
            200, text=_build_elexon_xml(_sample_elexon_day_items(day, null_first_wind=null_wind))
        )

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    elexon = ElexonClientResource(http_audit=_MockHttpAudit(storage=storage))
    assets = [landing_elexon_generation, raw_elexon_generation]
    resources = {"storage": storage, "warehouse": warehouse, "elexon": elexon}

    # Spring clock change in Europe/London -> 46 periods.
    spring = dg.materialize(assets, resources=resources, partition_key="2026-03-29")
    assert spring.success

    # Autumn clock change -> 50 periods, plus 1 null generation_mw emits WARN without blocking.
    autumn = dg.materialize(assets, resources=resources, partition_key="2026-10-25")
    assert autumn.success
    evals = {e.check_name: e for e in autumn.get_asset_check_evaluations()}
    assert evals["elexon_generation_contract"].passed
    assert not evals["elexon_generation_no_null_mw"].passed
    assert evals["elexon_generation_no_null_mw"].severity == dg.AssetCheckSeverity.WARN

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        periods_by_day = dict(
            con.execute(
                """
                SELECT CAST(settlement_date AS VARCHAR), COUNT(DISTINCT settlement_period)
                FROM raw.elexon_generation
                GROUP BY settlement_date
                ORDER BY settlement_date
                """
            ).fetchall()
        )
    assert periods_by_day == {"2026-03-29": 46, "2026-10-25": 50}


def test_elexon_xml_parser_keeps_dom_memory_bounded_across_10x_records() -> None:
    def _measure_peak_bytes(item_count: int) -> int:
        item_xml = (
            "<AugmentedOutturnData>"
            "<Dataset>FUELHH</Dataset>"
            "<SettlementDate>2026-12-06</SettlementDate>"
            "<SettlementPeriod>1</SettlementPeriod>"
            "<StartTime>2026-12-06T00:00:00Z</StartTime>"
            "<FuelType>WIND</FuelType>"
            "<Generation>1234.5</Generation>"
            "<PublishTime>2026-12-06T00:35:00Z</PublishTime>"
            "</AugmentedOutturnData>"
        )
        raw_bytes = (
            "<DatasetResponseOfAugmentedOutturnData><Data>"
            + item_xml * item_count
            + "</Data></DatasetResponseOfAugmentedOutturnData>"
        ).encode("utf-8")
        stream = io.BytesIO(raw_bytes)
        fetched_at = datetime(2026, 12, 6, 1, 0, tzinfo=UTC)

        tracemalloc.start()
        try:
            count = 0
            for chunk in iter_elexon_fuelhh_chunks(stream, fetched_at, chunk_size=200):
                count += len(chunk)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        assert count == item_count
        return peak

    peak_1k = _measure_peak_bytes(1_000)
    peak_10k = _measure_peak_bytes(10_000)
    assert peak_10k < max(peak_1k * 2.0, 2 * 1024 * 1024)


def test_esett_volumes_check_respects_per_mba_null_conventions(tmp_path: Path) -> None:
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    now_utc = pd.Timestamp("2026-12-07T08:00:00Z")
    ts_utc = pd.Timestamp("2026-11-22T23:00:00Z")

    valid_df = pd.DataFrame(
        [
            {
                "mba": "FI",
                "delivery_date": date(2026, 11, 23),
                "timestamp_utc": ts_utc,
                "bio": 100.0,
                "hydro": 800.0,
                "nuclear": 2800.0,
                "other": 50.0,
                "solar": 0.0,
                "thermal": 150.0,
                "wind": 1600.0,
                "wind_offshore": None,
                "total": 5500.0,
                "ingested_at_utc": now_utc,
            },
            {
                "mba": "NO1",
                "delivery_date": date(2026, 11, 23),
                "timestamp_utc": ts_utc,
                "bio": None,
                "hydro": 4200.0,
                "nuclear": None,
                "other": 10.0,
                "solar": None,
                "thermal": 20.0,
                "wind": 350.0,
                "wind_offshore": None,
                "total": 4580.0,
                "ingested_at_utc": now_utc,
            },
            {
                "mba": "DK1",
                "delivery_date": date(2026, 11, 23),
                "timestamp_utc": ts_utc,
                "bio": None,
                "hydro": None,
                "nuclear": None,
                "other": 2100.0,
                "solar": None,
                "thermal": None,
                "wind": None,
                "wind_offshore": None,
                "total": 2100.0,
                "ingested_at_utc": now_utc,
            },
        ]
    )
    warehouse.replace_slice(
        schema="raw",
        table="esett_production_volumes",
        create_table_sql=CREATE_ESETT_VOLUMES_SQL,
        delete_where_sql="delivery_date = ?",
        delete_params=[date(2026, 11, 23)],
        columns=ESETT_VOLUMES_COLUMNS,
        df=valid_df,
    )

    ok_res = check_esett_volumes_core_columns_non_null(warehouse=warehouse)
    assert ok_res.passed

    broken_df = valid_df.copy()
    broken_df.loc[broken_df["mba"] == "FI", "wind"] = None
    warehouse.replace_slice(
        schema="raw",
        table="esett_production_volumes",
        create_table_sql=CREATE_ESETT_VOLUMES_SQL,
        delete_where_sql="delivery_date = ?",
        delete_params=[date(2026, 11, 23)],
        columns=ESETT_VOLUMES_COLUMNS,
        df=broken_df,
    )
    fail_res = check_esett_volumes_core_columns_non_null(warehouse=warehouse)
    assert not fail_res.passed
    assert "FI" in fail_res.metadata["violations"].value


def test_open_meteo_and_sweden_temp_graph_asset_end_to_end_and_blocking_guard(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    target_date = date(2026, 11, 23)
    weather_payloads = iter(
        [
            _build_open_meteo_json(target_date, drop_last=0),
            _build_open_meteo_json(target_date, drop_last=10),
        ]
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/archive":
            return httpx.Response(200, text=next(weather_payloads))
        if request.url.path == "/EXP16/MBAOptions":
            return httpx.Response(
                200,
                json=[{"country": "Sweden", "mbas": [{"name": "SE3", "code": "10Y1001A1001A46L"}]}],
            )
        if request.url.path == "/EXP16/Volumes":
            return httpx.Response(200, text=_build_exp16_se3_json(target_date))
        return httpx.Response(404)

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    http_audit = _MockHttpAudit(storage=storage)
    resources = {
        "storage": storage,
        "warehouse": warehouse,
        "open_meteo": OpenMeteoClientResource(http_audit=http_audit),
        "esett": ESettClientResource(http_audit=http_audit),
    }

    assert dg.materialize(
        [landing_open_meteo_weather, raw_open_meteo_weather],
        resources=resources,
        partition_key="2026-11-23|stockholm",
    ).success
    assert dg.materialize(
        [landing_esett_production_volumes, raw_esett_production_volumes],
        resources=resources,
        partition_key="2026-11-23|SE3",
    ).success
    assert dg.materialize(
        [sweden_temp_vs_generation_daily],
        resources=resources,
        partition_key="2026-11-23",
    ).success

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        row = con.execute(
            """
            SELECT
                matched_hours,
                avg_temperature_2m_c,
                avg_total_generation_mw,
                temp_generation_corr
            FROM analytics.sweden_temp_vs_generation_daily
            WHERE delivery_date = DATE '2026-11-23'
            """
        ).fetchone()
    assert row is not None
    assert row[0] == 24
    assert row[2] is not None and row[2] > 0
    assert row[3] is not None and -1.0 <= row[3] <= 1.0

    bad_weather = dg.materialize(
        [landing_open_meteo_weather, raw_open_meteo_weather],
        resources=resources,
        partition_key="2026-11-23|stockholm",
        raise_on_error=False,
    )
    evals = bad_weather.get_asset_check_evaluations()
    assert any(e.check_name == "open_meteo_expected_hourly_count" and not e.passed for e in evals)

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        hours_after = con.execute(
            """
            SELECT COUNT(*) FROM raw.open_meteo_hourly_weather
            WHERE site = 'stockholm' AND delivery_date = DATE '2026-11-23'
            """
        ).fetchone()[0]
    assert hours_after == 24


def test_blocking_check_skips_downstream_asset_in_same_run(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    downstream_ran = False

    @dg.asset(deps=[raw_elexon_generation], partitions_def=raw_elexon_generation.partitions_def)
    def downstream_elexon_consumer() -> None:
        nonlocal downstream_ran
        downstream_ran = True

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=(
                "<DatasetResponseOfAugmentedOutturnData><Data/>"
                "</DatasetResponseOfAugmentedOutturnData>"
            ),
        )

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    elexon = ElexonClientResource(http_audit=_MockHttpAudit(storage=storage))
    result = dg.materialize(
        [landing_elexon_generation, raw_elexon_generation, downstream_elexon_consumer],
        resources={"storage": storage, "warehouse": warehouse, "elexon": elexon},
        partition_key="2026-12-06",
        raise_on_error=False,
    )
    assert not result.success
    assert not downstream_ran
