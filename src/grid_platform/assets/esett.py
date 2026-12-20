import json
from datetime import UTC, datetime

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.scope import RunScopeResource
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource
from grid_platform.settings import PARIS_TZ, paris_day_utc_window, to_snake_case

SOURCE_NAME = "esett"
DATASET_NAME = "imbalance_prices"

CREATE_ESETT_PRICES_SQL = """
CREATE TABLE IF NOT EXISTS raw.esett_imbalance_prices (
    mba VARCHAR NOT NULL,
    delivery_date DATE NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    imbl_sales_price DOUBLE,
    imbl_purchase_price DOUBLE,
    up_reg_price DOUBLE,
    down_reg_price DOUBLE,
    main_dir_reg_power_per_mba DOUBLE,
    imbl_spot_difference_price DOUBLE,
    up_reg_price_frr_a DOUBLE,
    down_reg_price_frr_a DOUBLE,
    value_of_avoided_activation DOUBLE,
    incentivising_component DOUBLE,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (mba, timestamp_utc)
)
"""

ESETT_PRICES_COLUMNS = [
    "mba",
    "delivery_date",
    "timestamp_utc",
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
    "ingested_at_utc",
]

NUMERIC_COLUMNS = [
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


@dg.asset(
    group_name="esett",
    kinds={"python", "json"},
    description="Verbatim eSett EXP14 imbalance prices JSON, resolving EIC codes dynamically.",
)
def landing_esett_imbalance_prices(
    context: dg.AssetExecutionContext,
    run_scope: RunScopeResource,
    storage: BaseStorageResource,
    esett: ESettClientResource,
) -> dg.MaterializeResult:
    mba = run_scope.esett_mba
    delivery_date = run_scope.resolve_delivery_date(context)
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
        dataset=DATASET_NAME,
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
    description="Parse eSett EXP14 landing JSON aligned to Europe/Paris and load into raw schema.",
)
def raw_esett_imbalance_prices(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    run_scope: RunScopeResource,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> dg.MaterializeResult:
    mba = run_scope.esett_mba
    delivery_date = run_scope.resolve_delivery_date(context)
    scope_key = f"mba={mba}"

    landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
        SOURCE_NAME, DATASET_NAME, scope_key, delivery_date
    )

    records: list[dict] = json.loads(raw_text)
    if not records:
        raise ValueError(
            f"Empty eSett EXP14 response for MBA={mba} on {delivery_date.isoformat()}. "
            f"Check EIC code resolution or settlement publication lag."
        )

    normalized_rows = [{to_snake_case(k): v for k, v in row.items()} for row in records]
    raw_df = pd.DataFrame(normalized_rows)

    timestamps_utc = pd.to_datetime(raw_df["timestamp_utc"], utc=True)
    start_utc, end_utc = paris_day_utc_window(delivery_date)

    mask = (timestamps_utc >= pd.Timestamp(start_utc)) & (timestamps_utc < pd.Timestamp(end_utc))
    raw_df = raw_df.loc[mask].reset_index(drop=True)
    timestamps_utc = timestamps_utc.loc[mask].reset_index(drop=True)
    timestamps_paris = timestamps_utc.dt.tz_convert(PARIS_TZ)

    df = pd.DataFrame(
        {
            "mba": raw_df["mba"].astype(str),
            "delivery_date": timestamps_paris.dt.date,
            "timestamp_utc": timestamps_utc,
        }
    )
    for col in NUMERIC_COLUMNS:
        series = raw_df[col] if col in raw_df.columns else pd.Series([None] * len(raw_df))
        df[col] = pd.to_numeric(series, errors="coerce").astype("float64")

    df["ingested_at_utc"] = pd.Timestamp(fetched_at_utc)
    df = df.sort_values("timestamp_utc").drop_duplicates(subset=["mba", "timestamp_utc"])

    null_counts = {col: int(df[col].isna().sum()) for col in NUMERIC_COLUMNS}
    stats = warehouse.replace_slice(
        schema="raw",
        table="esett_imbalance_prices",
        create_table_sql=CREATE_ESETT_PRICES_SQL,
        delete_where_sql="mba = ? AND delivery_date = ?",
        delete_params=[mba, delivery_date],
        columns=ESETT_PRICES_COLUMNS,
        df=df,
    )

    sales_non_null = df["imbl_sales_price"].dropna()
    return dg.MaterializeResult(
        metadata={
            "mba": mba,
            "delivery_date": delivery_date.isoformat(),
            "source_landing_file": landing_name,
            "row_count": len(df),
            "null_counts": dg.MetadataValue.json(null_counts),
            "min_imbl_sales_price": float(sales_non_null.min())
            if not sales_non_null.empty
            else None,
            "max_imbl_sales_price": float(sales_non_null.max())
            if not sales_non_null.empty
            else None,
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(
                df[["mba", "timestamp_utc", "imbl_sales_price", "up_reg_price", "down_reg_price"]]
                .head(config.preview_rows)
                .to_markdown(index=False)
            ),
        }
    )
