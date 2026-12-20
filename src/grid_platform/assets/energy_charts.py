import json
from datetime import UTC, date, datetime

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.partitions import (
    ENERGY_CHARTS_PARTITIONS,
    chunk_date_ranges,
    group_multi_partition_dates,
)
from grid_platform.resources.energy_charts import EnergyChartsClientResource
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource
from grid_platform.settings import PARIS_TZ, paris_day_utc_window

SOURCE_NAME = "energy_charts"
DATASET_NAME = "spot_prices"
MAX_CHUNK_DAYS = 14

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


def _parse_energy_charts_payload(
    bidding_zone: str,
    raw_text: str,
    fetched_at_utc: datetime,
) -> pd.DataFrame:
    payload = json.loads(raw_text)
    unix_seconds: list[int] = payload.get("unix_seconds", [])
    prices: list[float | None] = payload.get("price", [])

    if len(unix_seconds) != len(prices):
        raise ValueError(
            f"Mismatched array lengths in Energy-Charts payload for {bidding_zone}: "
            f"{len(unix_seconds)} timestamps vs {len(prices)} prices"
        )
    if not unix_seconds:
        raise ValueError(f"Empty Energy-Charts payload for {bidding_zone}")

    timestamps_utc = pd.to_datetime(unix_seconds, unit="s", utc=True)
    timestamps_paris = timestamps_utc.tz_convert(PARIS_TZ)
    resolution_minutes = (
        int((unix_seconds[1] - unix_seconds[0]) // 60) if len(unix_seconds) >= 2 else 60
    )

    return pd.DataFrame(
        {
            "bidding_zone": bidding_zone,
            "delivery_date": timestamps_paris.date,
            "timestamp_utc": timestamps_utc,
            "price_eur_mwh": pd.Series(prices, dtype="float64"),
            "resolution_minutes": resolution_minutes,
            "ingested_at_utc": pd.Timestamp(fetched_at_utc),
        }
    )


def _slice_paris_day(df: pd.DataFrame, delivery_date: date) -> pd.DataFrame:
    start_utc, end_utc = paris_day_utc_window(delivery_date)
    mask = (df["timestamp_utc"] >= pd.Timestamp(start_utc)) & (
        df["timestamp_utc"] < pd.Timestamp(end_utc)
    )
    sliced = df.loc[mask].copy()
    sliced["delivery_date"] = delivery_date
    return sliced.sort_values("timestamp_utc").drop_duplicates(
        subset=["bidding_zone", "timestamp_utc"]
    )


@dg.asset(
    group_name="energy_charts",
    kinds={"python", "json"},
    partitions_def=ENERGY_CHARTS_PARTITIONS,
    backfill_policy=dg.BackfillPolicy.single_run(),
    description="Verbatim Energy-Charts JSON, chunked up to 14 days per HTTP call on backfills.",
)
def landing_energy_charts_spot_prices(
    context: dg.AssetExecutionContext,
    storage: BaseStorageResource,
    energy_charts: EnergyChartsClientResource,
) -> dg.MaterializeResult:
    grouped = group_multi_partition_dates(
        context.partition_keys, ENERGY_CHARTS_PARTITIONS, scope_dim="bzn"
    )
    http_calls = 0
    total_points = 0
    total_bytes = 0
    written_uris: list[str] = []

    for bidding_zone, dates in grouped.items():
        scope_key = f"bzn={bidding_zone}"
        for start_date, end_date in chunk_date_ranges(dates, max_days=MAX_CHUNK_DAYS):
            context.log.info(
                f"Fetching Energy-Charts {bidding_zone} "
                f"[{start_date.isoformat()}..{end_date.isoformat()}]"
            )
            raw_body = energy_charts.fetch_spot_prices_raw(
                bidding_zone=bidding_zone,
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
                run_id=context.run.run_id,
                job_name=context.job_name,
            )
            fetched_at_utc = datetime.now(UTC)
            http_calls += 1

            if start_date == end_date:
                uri = storage.write_landing_text(
                    source=SOURCE_NAME,
                    dataset=DATASET_NAME,
                    scope_key=scope_key,
                    delivery_date=start_date,
                    raw_body=raw_body,
                    fetched_at_utc=fetched_at_utc,
                )
            else:
                uri = storage.write_landing_chunk_text(
                    source=SOURCE_NAME,
                    dataset=DATASET_NAME,
                    scope_key=scope_key,
                    start_date=start_date,
                    end_date=end_date,
                    raw_body=raw_body,
                    fetched_at_utc=fetched_at_utc,
                )

            payload = json.loads(raw_body)
            total_points += len(payload.get("unix_seconds", []))
            total_bytes += len(raw_body.encode("utf-8"))
            written_uris.append(uri)

    return dg.MaterializeResult(
        metadata={
            "partitions_count": len(context.partition_keys),
            "bidding_zones": sorted(grouped.keys()),
            "http_calls": http_calls,
            "raw_points": total_points,
            "bytes": total_bytes,
            "landing_uris": dg.MetadataValue.json(written_uris),
        }
    )


@dg.asset(
    deps=[landing_energy_charts_spot_prices],
    group_name="energy_charts",
    kinds={"python", "sql"},
    partitions_def=ENERGY_CHARTS_PARTITIONS,
    backfill_policy=dg.BackfillPolicy.single_run(),
    description=(
        "Parse landing JSON per Europe/Paris delivery day and load raw.energy_charts_spot_prices."
    ),
)
def raw_energy_charts_spot_prices(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> dg.MaterializeResult:
    grouped = group_multi_partition_dates(
        context.partition_keys, ENERGY_CHARTS_PARTITIONS, scope_dim="bzn"
    )
    all_frames: list[pd.DataFrame] = []
    source_files: set[str] = set()
    rows_deleted = 0
    rows_inserted = 0
    total_table_rows = 0
    rows_per_partition: dict[str, int] = {}

    for bidding_zone, dates in grouped.items():
        scope_key = f"bzn={bidding_zone}"
        parsed_cache: dict[str, pd.DataFrame] = {}
        zone_frames: list[pd.DataFrame] = []

        for delivery_date in dates:
            landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
                SOURCE_NAME, DATASET_NAME, scope_key, delivery_date
            )
            source_files.add(landing_name)

            if landing_name not in parsed_cache:
                parsed_cache[landing_name] = _parse_energy_charts_payload(
                    bidding_zone, raw_text, fetched_at_utc
                )

            day_df = _slice_paris_day(parsed_cache[landing_name], delivery_date)
            if day_df.empty:
                raise ValueError(
                    f"No Energy-Charts intervals for {bidding_zone} on {delivery_date.isoformat()} "
                    f"in {landing_name}"
                )

            rows_per_partition[f"{bidding_zone}|{delivery_date.isoformat()}"] = len(day_df)
            zone_frames.append(day_df)

        zone_df = pd.concat(zone_frames, ignore_index=True)
        placeholders = ", ".join(["?"] * len(dates))
        stats = warehouse.replace_slice(
            schema="raw",
            table="energy_charts_spot_prices",
            create_table_sql=CREATE_SPOT_PRICES_SQL,
            delete_where_sql=f"bidding_zone = ? AND delivery_date IN ({placeholders})",
            delete_params=[bidding_zone, *dates],
            columns=SPOT_PRICES_COLUMNS,
            df=zone_df,
        )
        rows_deleted += stats["rows_deleted"]
        rows_inserted += stats["rows_inserted"]
        total_table_rows = stats["total_table_rows"]
        all_frames.append(zone_df)

    combined_df = pd.concat(all_frames, ignore_index=True)
    null_price_count = int(combined_df["price_eur_mwh"].isna().sum())
    non_null_prices = combined_df["price_eur_mwh"].dropna()

    return dg.MaterializeResult(
        metadata={
            "partitions_count": len(context.partition_keys),
            "source_landing_files": dg.MetadataValue.json(sorted(source_files)),
            "rows_per_partition": dg.MetadataValue.json(rows_per_partition),
            "row_count": len(combined_df),
            "null_price_count": null_price_count,
            "min_price_eur_mwh": float(non_null_prices.min())
            if not non_null_prices.empty
            else None,
            "max_price_eur_mwh": float(non_null_prices.max())
            if not non_null_prices.empty
            else None,
            "rows_deleted": rows_deleted,
            "rows_inserted": rows_inserted,
            "total_table_rows": total_table_rows,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(
                combined_df.head(config.preview_rows).to_markdown(index=False)
            ),
        }
    )
