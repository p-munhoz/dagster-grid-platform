from collections import defaultdict
from datetime import date, timedelta

import dagster as dg

DAILY_PARTITIONS = dg.DailyPartitionsDefinition(
    start_date="2026-01-01",
    timezone="Europe/Paris",
    end_offset=1,
)

# Day-ahead spot prices publish for D+1 around 13:00 CET/CEST; end_offset=2 makes tomorrow's
# partition valid at the 14:30 Europe/Paris schedule tick (end_offset=1 stops at today).
ENERGY_CHARTS_DAILY_PARTITIONS = dg.DailyPartitionsDefinition(
    start_date="2026-01-01",
    timezone="Europe/Paris",
    end_offset=2,
)

ENERGY_CHARTS_ZONES = ["FR", "DE-LU", "BE", "NL", "ES"]
ENERGY_CHARTS_PARTITIONS = dg.MultiPartitionsDefinition(
    {
        "date": ENERGY_CHARTS_DAILY_PARTITIONS,
        "bzn": dg.StaticPartitionsDefinition(ENERGY_CHARTS_ZONES),
    }
)

ESETT_MBAS = ["FI", "SE3", "NO1", "DK1"]
ESETT_PARTITIONS = dg.MultiPartitionsDefinition(
    {
        "date": DAILY_PARTITIONS,
        "mba": dg.StaticPartitionsDefinition(ESETT_MBAS),
    }
)

WEATHER_SITES: dict[str, tuple[float, float]] = {
    "berlin": (52.5200, 13.4050),
    "stockholm": (59.3293, 18.0686),
}
OPEN_METEO_PARTITIONS = dg.MultiPartitionsDefinition(
    {
        "date": DAILY_PARTITIONS,
        "site": dg.StaticPartitionsDefinition(sorted(WEATHER_SITES.keys())),
    }
)

FLAKY_RUN_PARTITIONS = dg.DynamicPartitionsDefinition(name="flaky_feed_run")


def parse_multi_partition_key(
    key: str | dg.MultiPartitionKey,
    partitions_def: dg.MultiPartitionsDefinition,
) -> dict[str, str]:
    """Extract {dimension: value} whether given a MultiPartitionKey or its serialized string."""
    if isinstance(key, dg.MultiPartitionKey):
        return dict(key.keys_by_dimension)
    return dict(partitions_def.get_partition_key_from_str(key).keys_by_dimension)


def group_multi_partition_dates(
    partition_keys: list[str],
    partitions_def: dg.MultiPartitionsDefinition,
    scope_dim: str,
) -> dict[str, list[date]]:
    """Group multi-partition keys into {scope_value: sorted unique dates}."""
    grouped: dict[str, set[date]] = defaultdict(set)
    for key in partition_keys:
        dims = parse_multi_partition_key(key, partitions_def)
        grouped[dims[scope_dim]].add(date.fromisoformat(dims["date"]))
    return {scope: sorted(dates) for scope, dates in sorted(grouped.items())}


def chunk_date_ranges(dates: list[date], max_days: int = 14) -> list[tuple[date, date]]:
    """Collapse sorted dates into contiguous (start_date, end_date) chunks of at most max_days."""
    if max_days < 1:
        raise ValueError("max_days must be >= 1")
    if not dates:
        return []

    ordered = sorted(set(dates))
    chunks: list[tuple[date, date]] = []
    chunk_start = ordered[0]
    chunk_end = ordered[0]

    for current in ordered[1:]:
        is_contiguous = current == chunk_end + timedelta(days=1)
        within_limit = (current - chunk_start).days + 1 <= max_days
        if is_contiguous and within_limit:
            chunk_end = current
        else:
            chunks.append((chunk_start, chunk_end))
            chunk_start = current
            chunk_end = current

    chunks.append((chunk_start, chunk_end))
    return chunks
