import json
from datetime import UTC, date, datetime, timedelta
from typing import Any

import dagster as dg
import pandas as pd

from grid_platform.factory import SourceSpec, build_ingestion_assets
from grid_platform.partitions import (
    OPEN_METEO_PARTITIONS,
    WEATHER_SITES,
    parse_multi_partition_key,
)
from grid_platform.resources.open_meteo import OpenMeteoClientResource
from grid_platform.settings import PARIS_TZ, expected_paris_utc_grid, paris_day_utc_window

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


def _resolve_open_meteo_scope(
    context: dg.AssetExecutionContext,
) -> tuple[str, date, list[Any]]:
    site, delivery_date = _extract_site_and_date(context)
    return f"site={site}", delivery_date, [site, delivery_date]


def _fetch_open_meteo(
    context: dg.AssetExecutionContext,
    open_meteo: OpenMeteoClientResource,
) -> tuple[str, dict[str, Any]]:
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
    payload = json.loads(raw_body)
    return raw_body, {"site": site, "raw_hours": len(payload.get("hourly", {}).get("time", []))}


def _parse_open_meteo(
    raw_text: str,
    context: dg.AssetExecutionContext,
    fetched_at_utc: datetime,
) -> tuple[pd.DataFrame, bool, dict[str, Any]]:
    site, delivery_date = _extract_site_and_date(context)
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
    avg_temp = (
        round(float(df["temperature_2m_c"].mean()), 2)
        if actual_hours and df["temperature_2m_c"].notna().any()
        else None
    )
    return (
        df,
        contract_passed,
        {
            "site": site,
            "actual_hours": actual_hours,
            "expected_hours": expected_hours,
            "null_core_values": null_core,
            "avg_temperature_2m_c": avg_temp,
        },
    )


OPEN_METEO_SPEC = SourceSpec(
    source="open_meteo",
    dataset="hourly_weather",
    group_name="open_meteo",
    landing_asset_name="landing_open_meteo_weather",
    raw_asset_name="raw_open_meteo_weather",
    partitions_def=OPEN_METEO_PARTITIONS,
    client_resource_key="open_meteo",
    table_name="open_meteo_hourly_weather",
    create_table_sql=CREATE_OPEN_METEO_SQL,
    columns=OPEN_METEO_COLUMNS,
    delete_where_sql="site = ? AND delivery_date = ?",
    check_name="open_meteo_expected_hourly_count",
    check_description=(
        "Verify Europe/Paris hourly count (23, 24, or 25) and non-null temperature/pressure "
        "before writing raw.open_meteo_hourly_weather."
    ),
    resolve_scope=_resolve_open_meteo_scope,
    fetch_raw=_fetch_open_meteo,
    parse_and_validate=_parse_open_meteo,
    landing_description=(
        "Verbatim Open-Meteo Archive JSON covering [delivery_date - 1d, delivery_date] UTC "
        "so Europe/Paris midnight boundaries slice cleanly."
    ),
    raw_description=(
        "Slice Open-Meteo UTC timestamps to the Europe/Paris day, validate inline, and load "
        "raw.open_meteo_hourly_weather."
    ),
    pool="open_meteo",
    preview_columns=["site", "timestamp_utc", "temperature_2m_c", "surface_pressure_hpa"],
)

landing_open_meteo_weather, raw_open_meteo_weather = build_ingestion_assets(OPEN_METEO_SPEC)
