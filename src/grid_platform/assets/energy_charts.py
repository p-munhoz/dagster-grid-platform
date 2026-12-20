import json
from datetime import UTC, datetime

import dagster as dg
import duckdb
import httpx
import pandas as pd

from grid_platform.settings import (
    DEFAULT_BIDDING_ZONE,
    ENERGY_CHARTS_PRICE_URL,
    INSERT_CHUNK_SIZE,
    PARIS_TZ,
    latest_landing_price_path,
    new_landing_price_path,
    parse_landing_timestamp_utc,
    resolve_target_date,
    warehouse_path,
)


def fetch_energy_charts_prices_raw(bidding_zone: str, delivery_date: str) -> str:
    """Fetch day-ahead spot prices from Energy-Charts and return the verbatim response body."""
    response = httpx.get(
        ENERGY_CHARTS_PRICE_URL,
        params={"bzn": bidding_zone, "start": delivery_date, "end": delivery_date},
        timeout=30.0,
    )
    response.raise_for_status()
    return response.text


@dg.asset(
    group_name="energy_charts",
    kinds={"python", "json"},
    description="Verbatim JSON response from Energy-Charts archived with a UTC fetch timestamp.",
)
def landing_energy_charts_spot_prices(
    context: dg.AssetExecutionContext,
) -> dg.MaterializeResult:
    bidding_zone = DEFAULT_BIDDING_ZONE
    delivery_date = resolve_target_date(context)
    date_str = delivery_date.isoformat()

    context.log.info(f"Fetching Energy-Charts spot prices for {bidding_zone} on {date_str}")
    raw_body = fetch_energy_charts_prices_raw(bidding_zone=bidding_zone, delivery_date=date_str)
    fetched_at_utc = datetime.now(UTC)

    output_path = new_landing_price_path(bidding_zone, delivery_date, fetched_at_utc)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(raw_body, encoding="utf-8")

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
            "landing_path": dg.MetadataValue.path(str(output_path)),
        }
    )


@dg.asset(
    deps=[landing_energy_charts_spot_prices],
    group_name="energy_charts",
    kinds={"python", "duckdb"},
    description="Parse the latest landing JSON and load into raw.energy_charts_spot_prices.",
)
def raw_energy_charts_spot_prices(
    context: dg.AssetExecutionContext,
) -> dg.MaterializeResult:
    bidding_zone = DEFAULT_BIDDING_ZONE
    delivery_date = resolve_target_date(context)
    input_path = latest_landing_price_path(bidding_zone, delivery_date)
    fetched_at_utc = parse_landing_timestamp_utc(input_path)

    payload = json.loads(input_path.read_text(encoding="utf-8"))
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

    db_path = warehouse_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute(
            """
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
        )

        con.execute("BEGIN TRANSACTION")
        try:
            existing_row = con.execute(
                """
                SELECT COUNT(*)
                FROM raw.energy_charts_spot_prices
                WHERE bidding_zone = ? AND delivery_date = ?
                """,
                [bidding_zone, delivery_date],
            ).fetchone()
            rows_deleted = int(existing_row[0]) if existing_row else 0

            con.execute(
                """
                DELETE FROM raw.energy_charts_spot_prices
                WHERE bidding_zone = ? AND delivery_date = ?
                """,
                [bidding_zone, delivery_date],
            )

            rows_inserted = 0
            for start_idx in range(0, len(df), INSERT_CHUNK_SIZE):
                chunk = df.iloc[start_idx : start_idx + INSERT_CHUNK_SIZE]
                con.register("chunk_df", chunk)
                con.execute(
                    """
                    INSERT INTO raw.energy_charts_spot_prices (
                        bidding_zone,
                        delivery_date,
                        timestamp_utc,
                        price_eur_mwh,
                        resolution_minutes,
                        ingested_at_utc
                    )
                    SELECT
                        bidding_zone,
                        delivery_date,
                        timestamp_utc,
                        price_eur_mwh,
                        resolution_minutes,
                        ingested_at_utc
                    FROM chunk_df
                    """
                )
                con.unregister("chunk_df")
                rows_inserted += len(chunk)

            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        total_row = con.execute("SELECT COUNT(*) FROM raw.energy_charts_spot_prices").fetchone()
        total_table_rows = int(total_row[0]) if total_row else 0

    non_null_prices = df["price_eur_mwh"].dropna()
    min_price = float(non_null_prices.min()) if not non_null_prices.empty else None
    max_price = float(non_null_prices.max()) if not non_null_prices.empty else None

    context.log.info(
        f"Loaded {rows_inserted} rows (replaced {rows_deleted}) into "
        f"raw.energy_charts_spot_prices (total={total_table_rows})"
    )

    return dg.MaterializeResult(
        metadata={
            "bidding_zone": bidding_zone,
            "delivery_date": delivery_date.isoformat(),
            "source_landing_file": input_path.name,
            "row_count": len(df),
            "null_price_count": null_price_count,
            "resolution_minutes": resolution_minutes,
            "min_price_eur_mwh": min_price,
            "max_price_eur_mwh": max_price,
            "rows_deleted": rows_deleted,
            "rows_inserted": rows_inserted,
            "total_table_rows": total_table_rows,
            "warehouse_path": dg.MetadataValue.path(str(db_path)),
            "preview": dg.MetadataValue.md(df.head(5).to_markdown(index=False)),
        }
    )
