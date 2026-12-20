import os
from datetime import UTC, date, datetime, timedelta

import dagster as dg
from pydantic import field_validator

from grid_platform.settings import PARIS_TZ


class RunScopeResource(dg.ConfigurableResource):
    """Run-wide ingestion scope shared across landing and raw assets until Part 3 partitions."""

    delivery_date: str | None = None
    energy_charts_bzn: str = "FR"
    esett_mba: str = "FI"

    @field_validator("delivery_date")
    @classmethod
    def _validate_iso_date(cls, value: str | None) -> str | None:
        if value is not None:
            date.fromisoformat(value)
        return value

    def resolve_delivery_date(self, context: dg.AssetExecutionContext) -> date:
        if self.delivery_date:
            return date.fromisoformat(self.delivery_date)

        override = os.getenv("GRID_TARGET_DATE")
        if override:
            return date.fromisoformat(override)

        run_record = context.instance.get_run_record_by_id(context.run.run_id)
        if run_record and run_record.create_timestamp:
            ts = run_record.create_timestamp
            anchor_utc = (
                ts.astimezone(UTC)
                if isinstance(ts, datetime)
                else datetime.fromtimestamp(ts, tz=UTC)
            )
        else:
            anchor_utc = datetime.now(UTC)

        return (anchor_utc.astimezone(PARIS_TZ) - timedelta(days=1)).date()
