import re
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

PARIS_TZ = ZoneInfo("Europe/Paris")
LONDON_TZ = ZoneInfo("Europe/London")

_CAMEL_BOUNDARY_1 = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_BOUNDARY_2 = re.compile(r"([a-z0-9])([A-Z])")


def to_snake_case(name: str) -> str:
    """Convert camelCase or PascalCase API field names to snake_case."""
    step1 = _CAMEL_BOUNDARY_1.sub(r"\1_\2", name)
    return _CAMEL_BOUNDARY_2.sub(r"\1_\2", step1).lower()


def paris_day_utc_window(delivery_date: date) -> tuple[datetime, datetime]:
    """Return [start_utc, end_utc) for a business delivery day in Europe/Paris (DST-aware)."""
    start_local = datetime.combine(delivery_date, time.min, tzinfo=PARIS_TZ)
    end_local = datetime.combine(delivery_date + timedelta(days=1), time.min, tzinfo=PARIS_TZ)
    return start_local.astimezone(UTC), end_local.astimezone(UTC)


def expected_paris_intervals(delivery_date: date, resolution_minutes: int = 15) -> int:
    """Return expected interval count for a Europe/Paris day (92, 96, or 100 at 15-min MTU)."""
    if resolution_minutes <= 0:
        raise ValueError(f"resolution_minutes must be positive, got {resolution_minutes}")
    start_utc, end_utc = paris_day_utc_window(delivery_date)
    total_minutes = int((end_utc - start_utc).total_seconds() // 60)
    return total_minutes // resolution_minutes


def expected_paris_utc_grid(delivery_date: date, resolution_minutes: int = 15) -> set[datetime]:
    """Return the exact expected set of UTC interval timestamps for a Europe/Paris day."""
    if resolution_minutes <= 0:
        raise ValueError(f"resolution_minutes must be positive, got {resolution_minutes}")
    start_utc, end_utc = paris_day_utc_window(delivery_date)
    step = timedelta(minutes=resolution_minutes)
    grid: set[datetime] = set()
    cur = start_utc
    while cur < end_utc:
        grid.add(cur)
        cur += step
    return grid


def expected_gb_settlement_periods(settlement_date: date) -> int:
    """Return expected GB half-hourly settlement periods (46, 48, or 50 in Europe/London)."""
    start_local = datetime.combine(settlement_date, time.min, tzinfo=LONDON_TZ)
    end_local = datetime.combine(settlement_date + timedelta(days=1), time.min, tzinfo=LONDON_TZ)
    return int((end_local.astimezone(UTC) - start_local.astimezone(UTC)).total_seconds() // 1800)
