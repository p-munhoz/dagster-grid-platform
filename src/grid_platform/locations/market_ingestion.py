import dagster as dg

from grid_platform.discovery import discover_in_modules
from grid_platform.resources.wiring import build_ingestion_resources

INGESTION_MODULES = [
    "grid_platform.assets.energy_charts",
    "grid_platform.assets.esett",
    "grid_platform.assets.elexon",
    "grid_platform.assets.open_meteo",
    "grid_platform.assets.flaky_feed",
    "grid_platform.checks",
    "grid_platform.schedules",
    "grid_platform.sensors",
]

_discovered = discover_in_modules(INGESTION_MODULES)

defs = dg.Definitions(
    assets=_discovered.assets,
    asset_checks=_discovered.asset_checks,
    jobs=_discovered.jobs,
    schedules=_discovered.schedules,
    sensors=_discovered.sensors,
    resources=build_ingestion_resources(),
)
