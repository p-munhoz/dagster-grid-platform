import json
from datetime import date, datetime
from typing import Any

import dagster as dg
import pandas as pd

from grid_platform.factory import SourceSpec, build_ingestion_assets
from grid_platform.partitions import FLAKY_RUN_PARTITIONS
from grid_platform.resources.flaky_feed import FlakyFeedClientResource

EXPECTED_FORECAST_HOURS = 24

CREATE_FLAKY_FORECASTS_SQL = """
CREATE TABLE IF NOT EXISTS raw.flaky_forecasts (
    forecast_run_id VARCHAR NOT NULL,
    site VARCHAR NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    forecast_load_mw DOUBLE PRECISION,
    forecast_price_eur_mwh DOUBLE PRECISION,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (forecast_run_id, timestamp_utc)
)
"""

FLAKY_FORECASTS_COLUMNS = [
    "forecast_run_id",
    "site",
    "timestamp_utc",
    "forecast_load_mw",
    "forecast_price_eur_mwh",
    "ingested_at_utc",
]


def _resolve_flaky_scope(
    context: dg.AssetExecutionContext,
) -> tuple[str, date, list[Any]]:
    forecast_run_id = context.partition_key
    run_date = date.fromisoformat(forecast_run_id[:10])
    return f"run={forecast_run_id}", run_date, [forecast_run_id]


def _fetch_flaky(
    context: dg.AssetExecutionContext,
    flaky_feed: FlakyFeedClientResource,
) -> tuple[str, dict[str, Any]]:
    forecast_run_id = context.partition_key
    context.log.info(f"Fetching Flaky Feed forecast for run={forecast_run_id}")
    raw_body = flaky_feed.fetch_forecast_raw(
        forecast_run_id=forecast_run_id,
        run_id=context.run.run_id,
        job_name=context.job_name,
    )
    payload = json.loads(raw_body)
    return raw_body, {
        "forecast_run_id": forecast_run_id,
        "site": payload.get("site", "unknown"),
        "raw_points": len(payload.get("points", [])),
    }


def _parse_flaky(
    raw_text: str,
    context: dg.AssetExecutionContext,
    fetched_at_utc: datetime,
) -> tuple[pd.DataFrame, bool, dict[str, Any]]:
    forecast_run_id = context.partition_key
    payload = json.loads(raw_text)
    site = str(payload.get("site", "stockholm"))
    points = payload.get("points", [])

    if points:
        raw_df = pd.DataFrame(points)
        df = pd.DataFrame(
            {
                "forecast_run_id": forecast_run_id,
                "site": site,
                "timestamp_utc": pd.to_datetime(raw_df["timestamp_utc"], utc=True),
                "forecast_load_mw": pd.to_numeric(
                    raw_df["forecast_load_mw"], errors="coerce"
                ).astype("float64"),
                "forecast_price_eur_mwh": pd.to_numeric(
                    raw_df["forecast_price_eur_mwh"], errors="coerce"
                ).astype("float64"),
                "ingested_at_utc": pd.Timestamp(fetched_at_utc),
            }
        )
        df = df.sort_values("timestamp_utc").drop_duplicates(
            subset=["forecast_run_id", "timestamp_utc"]
        )
    else:
        df = pd.DataFrame(columns=FLAKY_FORECASTS_COLUMNS)

    actual_hours = len(df)
    contract_passed = actual_hours == EXPECTED_FORECAST_HOURS
    return (
        df,
        contract_passed,
        {
            "forecast_run_id": forecast_run_id,
            "site": site,
            "actual_hours": actual_hours,
            "expected_hours": EXPECTED_FORECAST_HOURS,
        },
    )


FLAKY_FEED_SPEC = SourceSpec(
    source="flaky_feed",
    dataset="forecasts",
    group_name="flaky_feed",
    landing_asset_name="landing_flaky_forecast",
    raw_asset_name="raw_flaky_forecast",
    partitions_def=FLAKY_RUN_PARTITIONS,
    client_resource_key="flaky_feed",
    table_name="flaky_forecasts",
    create_table_sql=CREATE_FLAKY_FORECASTS_SQL,
    columns=FLAKY_FORECASTS_COLUMNS,
    delete_where_sql="forecast_run_id = ?",
    check_name="flaky_forecast_expected_hours",
    check_description=(
        "Verify every forecast run contains all 24 hourly horizon points before "
        "updating raw.flaky_forecasts."
    ),
    resolve_scope=_resolve_flaky_scope,
    fetch_raw=_fetch_flaky,
    parse_and_validate=_parse_flaky,
    landing_description=(
        "Fetch forecast JSON from Flaky Feed with exponential step retries and archive "
        "verbatim in landing storage."
    ),
    raw_description=(
        "Parse Flaky Feed landing JSON, validate 24-hour completeness inline, and load "
        "raw.flaky_forecasts."
    ),
    retry_policy=dg.RetryPolicy(
        max_retries=2,
        delay=1.0,
        backoff=dg.Backoff.EXPONENTIAL,
    ),
    pool="flaky_feed",
    preview_columns=[
        "forecast_run_id",
        "timestamp_utc",
        "forecast_load_mw",
        "forecast_price_eur_mwh",
    ],
)

landing_flaky_forecast, raw_flaky_forecast = build_ingestion_assets(FLAKY_FEED_SPEC)
