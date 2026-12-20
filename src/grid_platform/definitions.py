import dagster as dg

from grid_platform.discovery import validate_code_locations
from grid_platform.locations import grid_analytics, market_ingestion
from grid_platform.resources.wiring import build_dbt_resource, build_ingestion_resources


def get_code_locations() -> dict[str, dg.Definitions]:
    return {
        "market_ingestion": market_ingestion.defs,
        "grid_analytics": grid_analytics.defs,
    }


def _build_merged_defs() -> dg.Definitions:
    locations = get_code_locations()
    validate_code_locations(locations)
    ingestion_defs = locations["market_ingestion"]
    analytics_defs = locations["grid_analytics"]
    return dg.Definitions(
        assets=[*(ingestion_defs.assets or []), *(analytics_defs.assets or [])],
        asset_checks=[
            *(ingestion_defs.asset_checks or []),
            *(analytics_defs.asset_checks or []),
        ],
        jobs=[*(ingestion_defs.jobs or []), *(analytics_defs.jobs or [])],
        schedules=[
            *(ingestion_defs.schedules or []),
            *(analytics_defs.schedules or []),
        ],
        sensors=[*(ingestion_defs.sensors or []), *(analytics_defs.sensors or [])],
        resources={
            **build_ingestion_resources(),
            "dbt": build_dbt_resource(),
        },
    )


# Expose a single module-level Definitions object so `-m grid_platform.definitions` works cleanly.
defs = _build_merged_defs()
