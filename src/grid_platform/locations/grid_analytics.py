import dagster as dg

from grid_platform.discovery import discover_in_modules
from grid_platform.resources.wiring import build_analytics_resources

ANALYTICS_MODULES = [
    "grid_platform.assets.analytics",
    "grid_platform.assets.dbt",
]

_discovered = discover_in_modules(ANALYTICS_MODULES)

defs = dg.Definitions(
    assets=_discovered.assets,
    asset_checks=_discovered.asset_checks,
    jobs=_discovered.jobs,
    schedules=_discovered.schedules,
    sensors=_discovered.sensors,
    resources=build_analytics_resources(),
)
