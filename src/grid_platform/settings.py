import re
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

PARIS_TZ = ZoneInfo("Europe/Paris")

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
