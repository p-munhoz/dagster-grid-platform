from datetime import UTC, date, datetime
from pathlib import Path

import dagster as dg
import duckdb
import pandas as pd
import pytest

from grid_platform.assets.esett import CREATE_ESETT_VOLUMES_SQL, ESETT_VOLUMES_COLUMNS
from grid_platform.partitions import (
    DAILY_PARTITIONS,
    ENERGY_CHARTS_DAILY_PARTITIONS,
    ENERGY_CHARTS_PARTITIONS,
    ENERGY_CHARTS_ZONES,
    ESETT_MBAS,
    chunk_date_ranges,
    group_multi_partition_dates,
)
from grid_platform.resources.warehouse import DuckDBWarehouseResource
from grid_platform.schedules import (
    energy_charts_daily_schedule,
    esett_imbalance_daily_schedule,
    esett_volumes_lagged_schedule,
)
from grid_platform.settings import PARIS_TZ


def test_chunk_date_ranges_splits_at_max_days_and_gaps() -> None:
    dates = [date(2026, 10, day) for day in range(1, 18)] + [date(2026, 10, 25)]
    chunks = chunk_date_ranges(dates, max_days=14)
    assert chunks == [
        (date(2026, 10, 1), date(2026, 10, 14)),
        (date(2026, 10, 15), date(2026, 10, 17)),
        (date(2026, 10, 25), date(2026, 10, 25)),
    ]


def test_group_multi_partition_dates_groups_by_scope() -> None:
    keys = ["FR|2026-10-25", "DE-LU|2026-10-24", "FR|2026-10-24"]
    grouped = group_multi_partition_dates(keys, ENERGY_CHARTS_PARTITIONS, scope_dim="bzn")
    assert grouped == {
        "DE-LU": [date(2026, 10, 24)],
        "FR": [date(2026, 10, 24), date(2026, 10, 25)],
    }


def test_day_ahead_partition_offset_includes_tomorrow_at_1430_paris() -> None:
    tick = datetime(2026, 12, 8, 14, 30, tzinfo=PARIS_TZ)
    # end_offset=1 stops at today (2026-12-08); day-ahead D+1 requires end_offset=2.
    assert DAILY_PARTITIONS.get_partition_keys(current_time=tick)[-1] == "2026-12-08"
    assert (
        ENERGY_CHARTS_DAILY_PARTITIONS.get_partition_keys(current_time=tick)[-1]
        == "2026-12-09"
    )
    valid_keys = set(ENERGY_CHARTS_PARTITIONS.get_partition_keys(current_time=tick))
    assert "FR|2026-12-09" in valid_keys


def test_daily_schedules_emit_valid_partition_dates() -> None:
    tick = datetime(2026, 12, 7, 14, 30, tzinfo=PARIS_TZ)

    ec_ctx = dg.build_schedule_context(scheduled_execution_time=tick)
    ec_requests = energy_charts_daily_schedule(ec_ctx)
    valid_ec_keys = set(ENERGY_CHARTS_PARTITIONS.get_partition_keys(current_time=tick))
    assert len(ec_requests) == len(ENERGY_CHARTS_ZONES)
    assert all("2026-12-08" in str(req.partition_key) for req in ec_requests)
    assert all(str(req.partition_key) in valid_ec_keys for req in ec_requests)

    exp14_ctx = dg.build_schedule_context(scheduled_execution_time=tick)
    exp14_requests = esett_imbalance_daily_schedule(exp14_ctx)
    assert len(exp14_requests) == len(ESETT_MBAS)
    assert all("2026-12-06" in str(req.partition_key) for req in exp14_requests)


def test_esett_volumes_lagged_schedule_queries_warehouse_and_retries_missing(
    tmp_path: Path,
) -> None:
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "grid.duckdb"))
    loaded_df = pd.DataFrame(
        [
            {
                "mba": "FI",
                "delivery_date": date(2026, 11, 23),
                "timestamp_utc": pd.Timestamp("2026-11-23T00:00:00Z"),
                "bio": 100.0,
                "hydro": 1000.0,
                "nuclear": 3500.0,
                "other": 10.0,
                "solar": 0.0,
                "thermal": 200.0,
                "wind": 2500.0,
                "wind_offshore": 0.0,
                "total": 7310.0,
                "ingested_at_utc": pd.Timestamp(datetime(2026, 12, 7, tzinfo=UTC)),
            }
        ]
    )
    warehouse.replace_slice(
        schema="raw",
        table="esett_production_volumes",
        create_table_sql=CREATE_ESETT_VOLUMES_SQL,
        delete_where_sql="mba = ? AND delivery_date = ?",
        delete_params=["FI", date(2026, 11, 23)],
        columns=ESETT_VOLUMES_COLUMNS,
        df=loaded_df,
    )

    tick_day1 = datetime(2026, 12, 7, 7, 30, tzinfo=PARIS_TZ)
    with dg.build_schedule_context(
        scheduled_execution_time=tick_day1, resources={"warehouse": warehouse}
    ) as ctx_day1:
        reqs_day1 = esett_volumes_lagged_schedule(ctx_day1)

    # 7 days * 4 MBAs = 28, minus the 1 partition actually loaded in the warehouse = 27.
    assert len(reqs_day1) == 27
    keys_day1 = {str(req.partition_key) for req in reqs_day1}
    assert "2026-11-23|FI" not in keys_day1
    assert "2026-11-23|SE3" in keys_day1
    assert "2026-11-17|FI" in keys_day1

    # Next morning tick: still-missing 2026-11-23|SE3 gets a fresh run_key so it retries.
    tick_day2 = datetime(2026, 12, 8, 7, 30, tzinfo=PARIS_TZ)
    with dg.build_schedule_context(
        scheduled_execution_time=tick_day2, resources={"warehouse": warehouse}
    ) as ctx_day2:
        reqs_day2 = esett_volumes_lagged_schedule(ctx_day2)

    se3_day1 = next(r for r in reqs_day1 if str(r.partition_key) == "2026-11-23|SE3")
    se3_day2 = next(r for r in reqs_day2 if str(r.partition_key) == "2026-11-23|SE3")
    assert se3_day1.run_key != se3_day2.run_key
    assert "tick=2026-12-08" in (se3_day2.run_key or "")


def test_esett_volumes_lagged_schedule_propagates_corrupt_warehouse_error(
    tmp_path: Path,
) -> None:
    corrupt_db = tmp_path / "corrupt.duckdb"
    corrupt_db.write_bytes(b"not a valid duckdb file")
    warehouse = DuckDBWarehouseResource(db_path=str(corrupt_db))
    tick = datetime(2026, 12, 7, 7, 30, tzinfo=PARIS_TZ)

    with dg.build_schedule_context(
        scheduled_execution_time=tick, resources={"warehouse": warehouse}
    ) as ctx:
        with pytest.raises(duckdb.Error):
            esett_volumes_lagged_schedule(ctx)
