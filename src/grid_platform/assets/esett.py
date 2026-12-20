import json
from collections.abc import Iterator
from datetime import UTC, date, datetime

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.partitions import ESETT_PARTITIONS, parse_multi_partition_key
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource
from grid_platform.settings import (
    PARIS_TZ,
    expected_paris_intervals,
    expected_paris_utc_grid,
    paris_day_utc_window,
    to_snake_case,
)

SOURCE_NAME = "esett"
PRICES_DATASET = "imbalance_prices"
VOLUMES_DATASET = "production_volumes"

CREATE_ESETT_PRICES_SQL = """
CREATE TABLE IF NOT EXISTS raw.esett_imbalance_prices (
    mba VARCHAR NOT NULL,
    delivery_date DATE NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    imbl_sales_price DOUBLE PRECISION,
    imbl_purchase_price DOUBLE PRECISION,
    up_reg_price DOUBLE PRECISION,
    down_reg_price DOUBLE PRECISION,
    main_dir_reg_power_per_mba DOUBLE PRECISION,
    imbl_spot_difference_price DOUBLE PRECISION,
    up_reg_price_frr_a DOUBLE PRECISION,
    down_reg_price_frr_a DOUBLE PRECISION,
    value_of_avoided_activation DOUBLE PRECISION,
    incentivising_component DOUBLE PRECISION,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (mba, timestamp_utc)
)
"""

ESETT_PRICES_NUMERIC_COLUMNS = [
    "imbl_sales_price",
    "imbl_purchase_price",
    "up_reg_price",
    "down_reg_price",
    "main_dir_reg_power_per_mba",
    "imbl_spot_difference_price",
    "up_reg_price_frr_a",
    "down_reg_price_frr_a",
    "value_of_avoided_activation",
    "incentivising_component",
]

ESETT_PRICES_COLUMNS = [
    "mba",
    "delivery_date",
    "timestamp_utc",
    *ESETT_PRICES_NUMERIC_COLUMNS,
    "ingested_at_utc",
]

CREATE_ESETT_VOLUMES_SQL = """
CREATE TABLE IF NOT EXISTS raw.esett_production_volumes (
    mba VARCHAR NOT NULL,
    delivery_date DATE NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    bio DOUBLE PRECISION,
    hydro DOUBLE PRECISION,
    nuclear DOUBLE PRECISION,
    other DOUBLE PRECISION,
    solar DOUBLE PRECISION,
    thermal DOUBLE PRECISION,
    wind DOUBLE PRECISION,
    wind_offshore DOUBLE PRECISION,
    total DOUBLE PRECISION,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (mba, timestamp_utc)
)
"""

ESETT_VOLUMES_NUMERIC_COLUMNS = [
    "bio",
    "hydro",
    "nuclear",
    "other",
    "solar",
    "thermal",
    "wind",
    "wind_offshore",
    "total",
]

ESETT_VOLUMES_COLUMNS = [
    "mba",
    "delivery_date",
    "timestamp_utc",
    *ESETT_VOLUMES_NUMERIC_COLUMNS,
    "ingested_at_utc",
]


def _extract_esett_partition(context: dg.AssetExecutionContext) -> tuple[str, date]:
    dims = parse_multi_partition_key(context.partition_key, ESETT_PARTITIONS)
    return dims["mba"], date.fromisoformat(dims["date"])


def _parse_esett_records(
    raw_text: str,
    delivery_date: date,
    fetched_at_utc: datetime,
    numeric_columns: list[str],
    all_columns: list[str],
) -> pd.DataFrame:
    records: list[dict] = json.loads(raw_text)
    if not records:
        return pd.DataFrame(columns=all_columns)

    normalized_rows = [{to_snake_case(k): v for k, v in row.items()} for row in records]
    raw_df = pd.DataFrame(normalized_rows)

    timestamps_utc = pd.to_datetime(raw_df["timestamp_utc"], utc=True)
    start_utc, end_utc = paris_day_utc_window(delivery_date)

    mask = (timestamps_utc >= pd.Timestamp(start_utc)) & (timestamps_utc < pd.Timestamp(end_utc))
    raw_df = raw_df.loc[mask].reset_index(drop=True)
    timestamps_utc = timestamps_utc.loc[mask].reset_index(drop=True)
    if raw_df.empty:
        return pd.DataFrame(columns=all_columns)

    timestamps_paris = timestamps_utc.dt.tz_convert(PARIS_TZ)
    df = pd.DataFrame(
        {
            "mba": raw_df["mba"].astype(str),
            "delivery_date": timestamps_paris.dt.date,
            "timestamp_utc": timestamps_utc,
        }
    )
    for col in numeric_columns:
        series = raw_df[col] if col in raw_df.columns else pd.Series([None] * len(raw_df))
        df[col] = pd.to_numeric(series, errors="coerce").astype("float64")

    df["ingested_at_utc"] = pd.Timestamp(fetched_at_utc)
    return df.sort_values("timestamp_utc").drop_duplicates(subset=["mba", "timestamp_utc"])


@dg.asset(
    group_name="esett",
    kinds={"python", "json"},
    partitions_def=ESETT_PARTITIONS,
    backfill_policy=dg.BackfillPolicy.multi_run(max_partitions_per_run=1),
    pool="esett",
    description="Verbatim eSett EXP14 imbalance prices JSON for one (MBA, Europe/Paris day).",
)
def landing_esett_imbalance_prices(
    context: dg.AssetExecutionContext,
    storage: BaseStorageResource,
    esett: ESettClientResource,
) -> dg.MaterializeResult:
    mba, delivery_date = _extract_esett_partition(context)
    start_utc, end_utc = paris_day_utc_window(delivery_date)

    context.log.info(
        f"Fetching eSett EXP14 prices for MBA={mba} delivery_date={delivery_date.isoformat()} "
        f"[{start_utc.isoformat()} -> {end_utc.isoformat()})"
    )
    eic_code, raw_body = esett.fetch_imbalance_prices_raw(
        mba_name=mba,
        start_utc=start_utc,
        end_utc=end_utc,
        run_id=context.run.run_id,
        job_name=context.job_name,
    )
    fetched_at_utc = datetime.now(UTC)

    output_uri = storage.write_landing_text(
        source=SOURCE_NAME,
        dataset=PRICES_DATASET,
        scope_key=f"mba={mba}",
        delivery_date=delivery_date,
        raw_body=raw_body,
        fetched_at_utc=fetched_at_utc,
    )

    records = json.loads(raw_body)
    return dg.MaterializeResult(
        metadata={
            "mba": mba,
            "eic_code": eic_code,
            "delivery_date": delivery_date.isoformat(),
            "fetched_at_utc": fetched_at_utc.isoformat(),
            "raw_records": len(records),
            "bytes": len(raw_body.encode("utf-8")),
            "landing_uri": output_uri,
        }
    )


@dg.asset(
    deps=[landing_esett_imbalance_prices],
    group_name="esett",
    kinds={"python", "sql"},
    partitions_def=ESETT_PARTITIONS,
    backfill_policy=dg.BackfillPolicy.multi_run(max_partitions_per_run=1),
    output_required=False,
    check_specs=[
        dg.AssetCheckSpec(
            name="esett_imbalance_prices_expected_interval_count",
            asset="raw_esett_imbalance_prices",
            blocking=True,
            description=(
                "Verify every Europe/Paris 15-minute interval (92, 96, or 100) is present "
                "before updating raw.esett_imbalance_prices."
            ),
        )
    ],
    description=(
        "Parse eSett EXP14 landing JSON aligned to Europe/Paris, validate interval completeness "
        "inline, and load raw.esett_imbalance_prices."
    ),
)
def raw_esett_imbalance_prices(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult]:
    mba, delivery_date = _extract_esett_partition(context)
    landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
        SOURCE_NAME, PRICES_DATASET, f"mba={mba}", delivery_date
    )

    df = _parse_esett_records(
        raw_text=raw_text,
        delivery_date=delivery_date,
        fetched_at_utc=fetched_at_utc,
        numeric_columns=ESETT_PRICES_NUMERIC_COLUMNS,
        all_columns=ESETT_PRICES_COLUMNS,
    )

    actual_rows = len(df)
    expected_rows = expected_paris_intervals(delivery_date, resolution_minutes=15)
    expected_grid = expected_paris_utc_grid(delivery_date, resolution_minutes=15)
    actual_grid = {ts.to_pydatetime().astimezone(UTC) for ts in df["timestamp_utc"]}
    contract_passed = actual_grid == expected_grid and actual_rows == len(expected_grid)

    stats = {"rows_deleted": 0, "rows_inserted": 0, "total_table_rows": None}
    if contract_passed:
        stats = warehouse.replace_slice(
            schema="raw",
            table="esett_imbalance_prices",
            create_table_sql=CREATE_ESETT_PRICES_SQL,
            delete_where_sql="mba = ? AND delivery_date = ?",
            delete_params=[mba, delivery_date],
            columns=ESETT_PRICES_COLUMNS,
            df=df,
        )
    else:
        context.log.error(
            f"Blocking eSett EXP14 contract failed for {mba}|{delivery_date.isoformat()} "
            f"(actual={actual_rows}, expected={expected_rows}); skipped warehouse write."
        )

    sales_non_null = df["imbl_sales_price"].dropna() if actual_rows else pd.Series(dtype="float64")
    preview_md = (
        df[["mba", "timestamp_utc", "imbl_sales_price", "up_reg_price", "down_reg_price"]]
        .head(config.preview_rows)
        .to_markdown(index=False)
        if actual_rows
        else "_No valid eSett EXP14 rows parsed._"
    )
    check_result = dg.AssetCheckResult(
        check_name="esett_imbalance_prices_expected_interval_count",
        passed=contract_passed,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "actual_intervals": actual_rows,
            "expected_intervals": expected_rows,
            "warehouse_written": contract_passed,
        },
    )
    if not contract_passed:
        yield check_result
        return

    yield dg.MaterializeResult(
        metadata={
            "mba": mba,
            "delivery_date": delivery_date.isoformat(),
            "source_landing_file": landing_name,
            "row_count": actual_rows,
            "expected_intervals": expected_rows,
            "warehouse_written": contract_passed,
            "min_imbl_sales_price": float(sales_non_null.min())
            if not sales_non_null.empty
            else None,
            "max_imbl_sales_price": float(sales_non_null.max())
            if not sales_non_null.empty
            else None,
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(preview_md),
        },
        check_results=[check_result],
    )


@dg.asset(
    group_name="esett",
    kinds={"python", "json"},
    partitions_def=ESETT_PARTITIONS,
    backfill_policy=dg.BackfillPolicy.multi_run(max_partitions_per_run=1),
    pool="esett",
    description=(
        "Verbatim eSett EXP16 production volumes JSON (settlement publication lag ~14 days)."
    ),
)
def landing_esett_production_volumes(
    context: dg.AssetExecutionContext,
    storage: BaseStorageResource,
    esett: ESettClientResource,
) -> dg.MaterializeResult:
    mba, delivery_date = _extract_esett_partition(context)
    start_utc, end_utc = paris_day_utc_window(delivery_date)

    context.log.info(
        f"Fetching eSett EXP16 volumes for MBA={mba} delivery_date={delivery_date.isoformat()} "
        f"[{start_utc.isoformat()} -> {end_utc.isoformat()})"
    )
    eic_code, raw_body = esett.fetch_production_volumes_raw(
        mba_name=mba,
        start_utc=start_utc,
        end_utc=end_utc,
        run_id=context.run.run_id,
        job_name=context.job_name,
    )
    fetched_at_utc = datetime.now(UTC)

    output_uri = storage.write_landing_text(
        source=SOURCE_NAME,
        dataset=VOLUMES_DATASET,
        scope_key=f"mba={mba}",
        delivery_date=delivery_date,
        raw_body=raw_body,
        fetched_at_utc=fetched_at_utc,
    )

    records = json.loads(raw_body)
    return dg.MaterializeResult(
        metadata={
            "mba": mba,
            "eic_code": eic_code,
            "delivery_date": delivery_date.isoformat(),
            "fetched_at_utc": fetched_at_utc.isoformat(),
            "raw_records": len(records),
            "bytes": len(raw_body.encode("utf-8")),
            "landing_uri": output_uri,
        }
    )


@dg.asset(
    deps=[landing_esett_production_volumes],
    group_name="esett",
    kinds={"python", "sql"},
    partitions_def=ESETT_PARTITIONS,
    backfill_policy=dg.BackfillPolicy.multi_run(max_partitions_per_run=1),
    output_required=False,
    check_specs=[
        dg.AssetCheckSpec(
            name="esett_production_volumes_expected_interval_count",
            asset="raw_esett_production_volumes",
            blocking=True,
            description=(
                "Verify every Europe/Paris 15-minute interval (92, 96, or 100) is present "
                "before updating raw.esett_production_volumes."
            ),
        )
    ],
    description=(
        "Parse eSett EXP16 landing JSON aligned to Europe/Paris, validate interval completeness "
        "inline, and load raw.esett_production_volumes."
    ),
)
def raw_esett_production_volumes(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult]:
    mba, delivery_date = _extract_esett_partition(context)
    landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
        SOURCE_NAME, VOLUMES_DATASET, f"mba={mba}", delivery_date
    )

    df = _parse_esett_records(
        raw_text=raw_text,
        delivery_date=delivery_date,
        fetched_at_utc=fetched_at_utc,
        numeric_columns=ESETT_VOLUMES_NUMERIC_COLUMNS,
        all_columns=ESETT_VOLUMES_COLUMNS,
    )

    actual_rows = len(df)
    expected_rows = expected_paris_intervals(delivery_date, resolution_minutes=15)
    expected_grid = expected_paris_utc_grid(delivery_date, resolution_minutes=15)
    actual_grid = {ts.to_pydatetime().astimezone(UTC) for ts in df["timestamp_utc"]}
    contract_passed = actual_grid == expected_grid and actual_rows == len(expected_grid)

    stats = {"rows_deleted": 0, "rows_inserted": 0, "total_table_rows": None}
    if contract_passed:
        stats = warehouse.replace_slice(
            schema="raw",
            table="esett_production_volumes",
            create_table_sql=CREATE_ESETT_VOLUMES_SQL,
            delete_where_sql="mba = ? AND delivery_date = ?",
            delete_params=[mba, delivery_date],
            columns=ESETT_VOLUMES_COLUMNS,
            df=df,
        )
    else:
        context.log.error(
            f"Blocking eSett EXP16 contract failed for {mba}|{delivery_date.isoformat()} "
            f"(actual={actual_rows}, expected={expected_rows}); skipped warehouse write."
        )

    wind_non_null = df["wind"].dropna() if actual_rows else pd.Series(dtype="float64")
    total_non_null = df["total"].dropna() if actual_rows else pd.Series(dtype="float64")
    preview_md = (
        df[["mba", "timestamp_utc", "hydro", "nuclear", "wind", "total"]]
        .head(config.preview_rows)
        .to_markdown(index=False)
        if actual_rows
        else "_No valid eSett EXP16 rows parsed._"
    )
    check_result = dg.AssetCheckResult(
        check_name="esett_production_volumes_expected_interval_count",
        passed=contract_passed,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "actual_intervals": actual_rows,
            "expected_intervals": expected_rows,
            "warehouse_written": contract_passed,
        },
    )
    if not contract_passed:
        yield check_result
        return

    yield dg.MaterializeResult(
        metadata={
            "mba": mba,
            "delivery_date": delivery_date.isoformat(),
            "source_landing_file": landing_name,
            "row_count": actual_rows,
            "expected_intervals": expected_rows,
            "warehouse_written": contract_passed,
            "avg_wind_mw": round(float(wind_non_null.mean()), 2)
            if not wind_non_null.empty
            else None,
            "avg_total_mw": round(float(total_non_null.mean()), 2)
            if not total_non_null.empty
            else None,
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(preview_md),
        },
        check_results=[check_result],
    )
