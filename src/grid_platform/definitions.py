import dagster as dg

from grid_platform.discovery import validate_code_locations
from grid_platform.locations.grid_analytics import defs as grid_analytics_defs
from grid_platform.locations.market_ingestion import defs as market_ingestion_defs
from grid_platform.resources.wiring import build_ingestion_resources

CODE_LOCATIONS: dict[str, dg.Definitions] = {
    "market_ingestion": market_ingestion_defs,
    "grid_analytics": grid_analytics_defs,
}

# Fail fast if two code locations own the same AssetKey or an external dependency is unresolved.
validate_code_locations(CODE_LOCATIONS)

# Convenience single-module Definitions for CLI commands (`-m grid_platform.definitions`).
defs = dg.Definitions(
    assets=[*(market_ingestion_defs.assets or []), *(grid_analytics_defs.assets or [])],
    asset_checks=[
        *(market_ingestion_defs.asset_checks or []),
        *(grid_analytics_defs.asset_checks or []),
    ],
    jobs=[*(market_ingestion_defs.jobs or []), *(grid_analytics_defs.jobs or [])],
    schedules=[
        *(market_ingestion_defs.schedules or []),
        *(grid_analytics_defs.schedules or []),
    ],
    sensors=[*(market_ingestion_defs.sensors or []), *(grid_analytics_defs.sensors or [])],
    resources=build_ingestion_resources(),
)
