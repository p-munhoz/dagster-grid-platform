import json
from collections.abc import Iterator
from datetime import UTC, date, datetime

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.partitions import FLAKY_RUN_PARTITIONS
from grid_platform.resources.flaky_feed import FlakyFeedClientResource
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource

SOURCE_NAME = "flaky_feed"
DATASET_NAME = "forecasts"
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


def _run_id_to_date(forecast_run_id: str) -> date:
    return date.fromisoformat(forecast_run_id[:10])


@dg.asset(
    group_name="flaky_feed",
    kinds={"python", "json"},
    partitions_def=FLAKY_RUN_PARTITIONS,
    retry_policy=dg.RetryPolicy(
        max_retries=2,
        delay=1.0,
        backoff=dg.Backoff.EXPONENTIAL,
    ),
    description=(
        "Fetch forecast JSON from Flaky Feed with exponential step retries and archive "
        "verbatim in landing storage."
    ),
)
def landing_flaky_forecast(
    context: dg.AssetExecutionContext,
    storage: BaseStorageResource,
    flaky_feed: FlakyFeedClientResource,
) -> dg.MaterializeResult:
    forecast_run_id = context.partition_key
    run_date = _run_id_to_date(forecast_run_id)

    context.log.info(f"Fetching Flaky Feed forecast for run={forecast_run_id}")
    raw_body = flaky_feed.fetch_forecast_raw(
        forecast_run_id=forecast_run_id,
        run_id=context.run.run_id,
        job_name=context.job_name,
    )
    fetched_at_utc = datetime.now(UTC)

    output_uri = storage.write_landing_text(
        source=SOURCE_NAME,
        dataset=DATASET_NAME,
        scope_key=f"run={forecast_run_id}",
        delivery_date=run_date,
        raw_body=raw_body,
        fetched_at_utc=fetched_at_utc,
    )

    payload = json.loads(raw_body)
    return dg.MaterializeResult(
        metadata={
            "forecast_run_id": forecast_run_id,
            "site": payload.get("site", "unknown"),
            "raw_points": len(payload.get("points", [])),
            "bytes": len(raw_body.encode("utf-8")),
            "landing_uri": output_uri,
        }
    )


@dg.asset(
    deps=[landing_flaky_forecast],
    group_name="flaky_feed",
    kinds={"python", "sql"},
    partitions_def=FLAKY_RUN_PARTITIONS,
    output_required=False,
    check_specs=[
        dg.AssetCheckSpec(
            name="flaky_forecast_expected_hours",
            asset="raw_flaky_forecast",
            blocking=True,
            description=(
                "Verify every forecast run contains all 24 hourly horizon points before "
                "updating raw.flaky_forecasts."
            ),
        )
    ],
    description=(
        "Parse Flaky Feed landing JSON, validate 24-hour completeness inline, and load "
        "raw.flaky_forecasts."
    ),
)
def raw_flaky_forecast(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult]:
    forecast_run_id = context.partition_key
    run_date = _run_id_to_date(forecast_run_id)
    landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
        SOURCE_NAME, DATASET_NAME, f"run={forecast_run_id}", run_date
    )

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

    stats = {"rows_deleted": 0, "rows_inserted": 0, "total_table_rows": None}
    if contract_passed:
        stats = warehouse.replace_slice(
            schema="raw",
            table="flaky_forecasts",
            create_table_sql=CREATE_FLAKY_FORECASTS_SQL,
            delete_where_sql="forecast_run_id = ?",
            delete_params=[forecast_run_id],
            columns=FLAKY_FORECASTS_COLUMNS,
            df=df,
        )
    else:
        context.log.error(
            f"Blocking Flaky Feed contract failed for {forecast_run_id} "
            f"(actual={actual_hours}, expected={EXPECTED_FORECAST_HOURS}); skipped warehouse write."
        )

    preview_md = (
        df[["forecast_run_id", "timestamp_utc", "forecast_load_mw", "forecast_price_eur_mwh"]]
        .head(config.preview_rows)
        .to_markdown(index=False)
        if actual_hours
        else "_No valid forecast rows parsed._"
    )

    check_result = dg.AssetCheckResult(
        check_name="flaky_forecast_expected_hours",
        passed=contract_passed,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "actual_hours": actual_hours,
            "expected_hours": EXPECTED_FORECAST_HOURS,
            "warehouse_written": contract_passed,
        },
    )
    if not contract_passed:
        yield check_result
        return

    yield dg.MaterializeResult(
        metadata={
            "forecast_run_id": forecast_run_id,
            "site": site,
            "source_landing_file": landing_name,
            "row_count": actual_hours,
            "expected_hours": EXPECTED_FORECAST_HOURS,
            "warehouse_written": contract_passed,
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(preview_md),
        },
        check_results=[check_result],
    )
