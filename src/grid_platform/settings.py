import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg

PARIS_TZ = ZoneInfo("Europe/Paris")
DEFAULT_BIDDING_ZONE = "FR"
ENERGY_CHARTS_PRICE_URL = "https://api.energy-charts.info/price"
INSERT_CHUNK_SIZE = 500
LANDING_TIMESTAMP_FMT = "%Y%m%dT%H%M%S%fZ"


def get_data_dir() -> Path:
    """Base directory for local landing snapshots and the DuckDB warehouse."""
    return Path(os.getenv("GRID_DATA_DIR", "data")).resolve()


def resolve_target_date(context: dg.AssetExecutionContext) -> date:
    """Resolve the business delivery date consistently across all assets in a run.

    Uses GRID_TARGET_DATE (YYYY-MM-DD) when set. Otherwise defaults to yesterday
    in Europe/Paris, anchored to the run's creation timestamp so a run crossing
    midnight never resolves different dates between landing and raw.
    """
    override = os.getenv("GRID_TARGET_DATE")
    if override:
        return date.fromisoformat(override)

    run_record = context.instance.get_run_record_by_id(context.run.run_id)
    if run_record and run_record.create_timestamp:
        ts = run_record.create_timestamp
        anchor_utc = (
            ts.astimezone(UTC) if isinstance(ts, datetime) else datetime.fromtimestamp(ts, tz=UTC)
        )
    else:
        anchor_utc = datetime.now(UTC)

    return (anchor_utc.astimezone(PARIS_TZ) - timedelta(days=1)).date()


def landing_price_dir(bidding_zone: str, delivery_date: date) -> Path:
    return (
        get_data_dir()
        / "landing"
        / "energy_charts"
        / "spot_prices"
        / f"bzn={bidding_zone}"
        / f"date={delivery_date.isoformat()}"
    )


def new_landing_price_path(
    bidding_zone: str,
    delivery_date: date,
    fetched_at_utc: datetime,
) -> Path:
    stamp = fetched_at_utc.astimezone(UTC).strftime(LANDING_TIMESTAMP_FMT)
    return landing_price_dir(bidding_zone, delivery_date) / f"{stamp}.json"


def latest_landing_price_path(bidding_zone: str, delivery_date: date) -> Path:
    directory = landing_price_dir(bidding_zone, delivery_date)
    files = sorted(directory.glob("*.json"))
    if not files:
        raise FileNotFoundError(
            f"No landing files found in {directory} for {bidding_zone} on "
            f"{delivery_date.isoformat()}"
        )
    return files[-1]


def parse_landing_timestamp_utc(landing_file: Path) -> datetime:
    return datetime.strptime(landing_file.stem, LANDING_TIMESTAMP_FMT).replace(tzinfo=UTC)


def warehouse_path() -> Path:
    return get_data_dir() / "warehouse" / "grid.duckdb"
