import json
from datetime import UTC, datetime

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.resources.energy_charts import EnergyChartsClientResource
from grid_platform.resources.scope import RunScopeResource
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource
from grid_platform.settings import PARIS_TZ

SOURCE_NAME = "energy_charts"
DATASET_NAME = "spot_prices"

CREATE_SPOT_PRICES_SQL = """
CREATE TABLE IF NOT EXISTS raw.energy_charts_spot_prices (
    bidding_zone VARCHAR NOT NULL,
    delivery_date DATE NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    price_eur_mwh DOUBLE,
    resolution_minutes INTEGER NOT NULL,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (bidding_zone, timestamp_utc)
)
"""

SPOT_PRICES_COLUMNS = [
    "bidding_zone",
    "delivery_date",
    "timestamp_utc",
    "price_eur_mwh",
    "resolution_minutes",
    "ingested_at_utc",
]


@dg.asset(
    group_name="energy_charts",
    kinds={"python", "json"},
    description="Verbatim JSON response from Energy-Charts archived with a UTC fetch timestamp.",
)
def landing_energy_charts_spot_prices(
    context: dg.AssetExecutionContext,
    run_scope: RunScopeResource,
    storage: BaseStorageResource,
    energy_charts: EnergyChartsClientResource,
) -> dg.MaterializeResult:
    bidding_zone = run_scope.energy_charts_bzn
    delivery_date = run_scope.resolve_delivery_date(context)
    date_str = delivery_date.isoformat()

    context.log.info(f"Fetching Energy-Charts spot prices for {bidding_zone} on {date_str}")
    raw_body = energy_charts.fetch_spot_prices_raw(
        bidding_zone=bidding_zone,
        delivery_date=date_str,
        run_id=context.run.run_id,
        job_name=context.job_name,
    )
    fetched_at_utc = datetime.now(UTC)

    output_uri = storage.write_landing_text(
        source=SOURCE_NAME,
        dataset=DATASET_NAME,
        scope_key=f"bzn={bidding_zone}",
        delivery_date=delivery_date,
        raw_body=raw_body,
        fetched_at_utc=fetched_at_utc,
    )

    payload = json.loads(raw_body)
    return dg.MaterializeResult(
        metadata={
            "bidding_zone": bidding_zone,
            "delivery_date": date_str,
            "fetched_at_utc": fetched_at_utc.isoformat(),
            "raw_points": len(payload.get("unix_seconds", [])),
            "bytes": len(raw_body.encode("utf-8")),
            "unit": payload.get("unit", "unknown"),
            "license": payload.get("license_info", "unknown"),
            "landing_uri": output_uri,
        }
    )


@dg.asset(
    deps=[landing_energy_charts_spot_prices],
    group_name="energy_charts",
    kinds={"python", "sql"},
    description="Parse the latest landing JSON and load into raw.energy_charts_spot_prices.",
)
def raw_energy_charts_spot_prices(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    run_scope: RunScopeResource,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> dg.MaterializeResult:
    bidding_zone = run_scope.energy_charts_bzn
    delivery_date = run_scope.resolve_delivery_date(context)
    scope_key = f"bzn={bidding_zone}"

    landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
        SOURCE_NAME, DATASET_NAME, scope_key, delivery_date
    )

    payload = json.loads(raw_text)
    unix_seconds: list[int] = payload.get("unix_seconds", [])
    prices: list[float | None] = payload.get("price", [])

    if len(unix_seconds) != len(prices):
        raise ValueError(
            f"Mismatched array lengths in Energy-Charts payload: "
            f"{len(unix_seconds)} timestamps vs {len(prices)} prices"
        )
    if not unix_seconds:
        raise ValueError(
            f"Empty Energy-Charts payload for {bidding_zone} on {delivery_date.isoformat()}"
        )

    timestamps_utc = pd.to_datetime(unix_seconds, unit="s", utc=True)
    timestamps_paris = timestamps_utc.tz_convert(PARIS_TZ)
    resolution_minutes = (
        int((unix_seconds[1] - unix_seconds[0]) // 60) if len(unix_seconds) >= 2 else 60
    )

    df = pd.DataFrame(
        {
            "bidding_zone": bidding_zone,
            "delivery_date": timestamps_paris.date,
            "timestamp_utc": timestamps_utc,
            "price_eur_mwh": pd.Series(prices, dtype="float64"),
            "resolution_minutes": resolution_minutes,
            "ingested_at_utc": pd.Timestamp(fetched_at_utc),
        }
    )

    null_price_count = int(df["price_eur_mwh"].isna().sum())
    if null_price_count > 0:
        context.log.warning(
            f"Found {null_price_count} null prices for {bidding_zone} "
            f"on {delivery_date.isoformat()}"
        )

    stats = warehouse.replace_slice(
        schema="raw",
        table="energy_charts_spot_prices",
        create_table_sql=CREATE_SPOT_PRICES_SQL,
        delete_where_sql="bidding_zone = ? AND delivery_date = ?",
        delete_params=[bidding_zone, delivery_date],
        columns=SPOT_PRICES_COLUMNS,
        df=df,
    )

    non_null_prices = df["price_eur_mwh"].dropna()
    min_price = float(non_null_prices.min()) if not non_null_prices.empty else None
    max_price = float(non_null_prices.max()) if not non_null_prices.empty else None

    return dg.MaterializeResult(
        metadata={
            "bidding_zone": bidding_zone,
            "delivery_date": delivery_date.isoformat(),
            "source_landing_file": landing_name,
            "row_count": len(df),
            "null_price_count": null_price_count,
            "resolution_minutes": resolution_minutes,
            "min_price_eur_mwh": min_price,
            "max_price_eur_mwh": max_price,
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(df.head(config.preview_rows).to_markdown(index=False)),
        }
    )
