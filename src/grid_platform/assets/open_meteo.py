import json
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.partitions import (
    OPEN_METEO_PARTITIONS,
    WEATHER_SITES,
    parse_multi_partition_key,
)
from grid_platform.resources.open_meteo import OpenMeteoClientResource
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource
from grid_platform.settings import PARIS_TZ, expected_paris_utc_grid, paris_day_utc_window

SOURCE_NAME = "open_meteo"
DATASET_NAME = "hourly_weather"

CREATE_OPEN_METEO_SQL = """
CREATE TABLE IF NOT EXISTS raw.open_meteo_hourly_weather (
    site VARCHAR NOT NULL,
    delivery_date DATE NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    temperature_2m_c DOUBLE PRECISION,
    relative_humidity_2m_pct DOUBLE PRECISION,
    wind_speed_10m_kmh DOUBLE PRECISION,
    surface_pressure_hpa DOUBLE PRECISION,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (site, timestamp_utc)
)
"""

OPEN_METEO_COLUMNS = [
    "site",
    "delivery_date",
    "timestamp_utc",
    "temperature_2m_c",
    "relative_humidity_2m_pct",
    "wind_speed_10m_kmh",
    "surface_pressure_hpa",
    "ingested_at_utc",
]


def _extract_site_and_date(context: dg.AssetExecutionContext) -> tuple[str, date]:
    dims = parse_multi_partition_key(context.partition_key, OPEN_METEO_PARTITIONS)
    return dims["site"], date.fromisoformat(dims["date"])


@dg.asset(
    group_name="open_meteo",
    kinds={"python", "json"},
    partitions_def=OPEN_METEO_PARTITIONS,
    description=(
        "Verbatim Open-Meteo Archive JSON covering [delivery_date - 1d, delivery_date] UTC "
        "so Europe/Paris midnight boundaries slice cleanly."
    ),
)
def landing_open_meteo_weather(
    context: dg.AssetExecutionContext,
    storage: BaseStorageResource,
    open_meteo: OpenMeteoClientResource,
) -> dg.MaterializeResult:
    site, delivery_date = _extract_site_and_date(context)
    latitude, longitude = WEATHER_SITES[site]
    fetch_start = (delivery_date - timedelta(days=1)).isoformat()
    fetch_end = delivery_date.isoformat()

    context.log.info(
        f"Fetching Open-Meteo archive for site={site} ({latitude}, {longitude}) "
        f"[{fetch_start}..{fetch_end}] UTC"
    )
    raw_body = open_meteo.fetch_hourly_archive_raw(
        latitude=latitude,
        longitude=longitude,
        start_date=fetch_start,
        end_date=fetch_end,
        run_id=context.run.run_id,
        job_name=context.job_name,
    )
    fetched_at_utc = datetime.now(UTC)

    output_uri = storage.write_landing_text(
        source=SOURCE_NAME,
        dataset=DATASET_NAME,
        scope_key=f"site={site}",
        delivery_date=delivery_date,
        raw_body=raw_body,
        fetched_at_utc=fetched_at_utc,
    )

    payload = json.loads(raw_body)
    hourly_times = payload.get("hourly", {}).get("time", [])
    return dg.MaterializeResult(
        metadata={
            "site": site,
            "delivery_date": delivery_date.isoformat(),
            "fetched_at_utc": fetched_at_utc.isoformat(),
            "raw_hours": len(hourly_times),
            "bytes": len(raw_body.encode("utf-8")),
            "landing_uri": output_uri,
        }
    )


@dg.asset(
    deps=[landing_open_meteo_weather],
    group_name="open_meteo",
    kinds={"python", "sql"},
    partitions_def=OPEN_METEO_PARTITIONS,
    output_required=False,
    check_specs=[
        dg.AssetCheckSpec(
            name="open_meteo_expected_hourly_count",
            asset="raw_open_meteo_weather",
            blocking=True,
            description=(
                "Verify Europe/Paris hourly count (23, 24, or 25) and non-null temperature/"
                "pressure before writing raw.open_meteo_hourly_weather."
            ),
        )
    ],
    description=(
        "Slice Open-Meteo UTC timestamps to the Europe/Paris day, validate inline, and load "
        "raw.open_meteo_hourly_weather."
    ),
)
def raw_open_meteo_weather(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult]:
    site, delivery_date = _extract_site_and_date(context)
    landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
        SOURCE_NAME, DATASET_NAME, f"site={site}", delivery_date
    )

    payload = json.loads(raw_text)
    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    start_utc, end_utc = paris_day_utc_window(delivery_date)
    expected_hours = int((end_utc - start_utc).total_seconds() // 3600)

    if times:
        # Open-Meteo omits the trailing 'Z' even when timezone=UTC is passed.
        timestamps_utc = pd.to_datetime(times, utc=True)
        raw_df = pd.DataFrame(
            {
                "site": site,
                "timestamp_utc": timestamps_utc,
                "temperature_2m_c": pd.to_numeric(
                    hourly.get("temperature_2m", []), errors="coerce"
                ),
                "relative_humidity_2m_pct": pd.to_numeric(
                    hourly.get("relative_humidity_2m", []), errors="coerce"
                ),
                "wind_speed_10m_kmh": pd.to_numeric(
                    hourly.get("wind_speed_10m", []), errors="coerce"
                ),
                "surface_pressure_hpa": pd.to_numeric(
                    hourly.get("surface_pressure", []), errors="coerce"
                ),
            }
        )
        mask = (raw_df["timestamp_utc"] >= pd.Timestamp(start_utc)) & (
            raw_df["timestamp_utc"] < pd.Timestamp(end_utc)
        )
        df = raw_df.loc[mask].copy().reset_index(drop=True)
        df["delivery_date"] = df["timestamp_utc"].dt.tz_convert(PARIS_TZ).dt.date
        df["ingested_at_utc"] = pd.Timestamp(fetched_at_utc)
        df = df[OPEN_METEO_COLUMNS].sort_values("timestamp_utc").drop_duplicates(
            subset=["site", "timestamp_utc"]
        )
    else:
        df = pd.DataFrame(columns=OPEN_METEO_COLUMNS)

    actual_hours = len(df)
    expected_grid = expected_paris_utc_grid(delivery_date, resolution_minutes=60)
    actual_grid = {ts.to_pydatetime().astimezone(UTC) for ts in df["timestamp_utc"]}
    null_core = (
        int(df["temperature_2m_c"].isna().sum() + df["surface_pressure_hpa"].isna().sum())
        if actual_hours
        else 0
    )
    contract_passed = (
        actual_grid == expected_grid and actual_hours == len(expected_grid) and null_core == 0
    )

    stats = {"rows_deleted": 0, "rows_inserted": 0, "total_table_rows": None}
    if contract_passed:
        stats = warehouse.replace_slice(
            schema="raw",
            table="open_meteo_hourly_weather",
            create_table_sql=CREATE_OPEN_METEO_SQL,
            delete_where_sql="site = ? AND delivery_date = ?",
            delete_params=[site, delivery_date],
            columns=OPEN_METEO_COLUMNS,
            df=df,
        )
    else:
        context.log.error(
            f"Blocking Open-Meteo contract failed for {site}|{delivery_date.isoformat()} "
            f"(actual={actual_hours}, expected={expected_hours}, null_core={null_core}); "
            "skipped warehouse write."
        )

    avg_temp = (
        round(float(df["temperature_2m_c"].mean()), 2)
        if actual_hours and df["temperature_2m_c"].notna().any()
        else None
    )
    preview_md = (
        df[["site", "timestamp_utc", "temperature_2m_c", "surface_pressure_hpa"]]
        .head(config.preview_rows)
        .to_markdown(index=False)
        if actual_hours
        else "_No valid weather rows parsed._"
    )

    check_result = dg.AssetCheckResult(
        check_name="open_meteo_expected_hourly_count",
        passed=contract_passed,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "actual_hours": actual_hours,
            "expected_hours": expected_hours,
            "null_core_values": null_core,
            "warehouse_written": contract_passed,
        },
    )
    if not contract_passed:
        yield check_result
        return

    yield dg.MaterializeResult(
        metadata={
            "site": site,
            "delivery_date": delivery_date.isoformat(),
            "source_landing_file": landing_name,
            "row_count": actual_hours,
            "expected_hours": expected_hours,
            "avg_temperature_2m_c": avg_temp,
            "warehouse_written": contract_passed,
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(preview_md),
        },
        check_results=[check_result],
    )
