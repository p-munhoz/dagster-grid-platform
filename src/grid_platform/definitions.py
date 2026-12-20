import os

import dagster as dg

from grid_platform.assets.analytics import sweden_temp_vs_generation_daily
from grid_platform.assets.elexon import (
    landing_elexon_generation,
    raw_elexon_generation,
)
from grid_platform.assets.energy_charts import (
    landing_energy_charts_spot_prices,
    raw_energy_charts_spot_prices,
)
from grid_platform.assets.esett import (
    landing_esett_imbalance_prices,
    landing_esett_production_volumes,
    raw_esett_imbalance_prices,
    raw_esett_production_volumes,
)
from grid_platform.assets.open_meteo import (
    landing_open_meteo_weather,
    raw_open_meteo_weather,
)
from grid_platform.checks import (
    check_elexon_generation_no_duplicates,
    check_esett_volumes_core_columns_non_null,
)
from grid_platform.resources.elexon import ElexonClientResource
from grid_platform.resources.energy_charts import EnergyChartsClientResource
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.open_meteo import OpenMeteoClientResource
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource
from grid_platform.schedules import (
    energy_charts_daily_job,
    energy_charts_daily_schedule,
    esett_imbalance_daily_job,
    esett_imbalance_daily_schedule,
    esett_volumes_lagged_job,
    esett_volumes_lagged_schedule,
)

data_dir = os.getenv("GRID_DATA_DIR", "data")
storage_resource = LocalStorageResource(base_dir=data_dir)
http_audit_resource = HttpAuditResource(storage=storage_resource)

defs = dg.Definitions(
    assets=[
        landing_energy_charts_spot_prices,
        raw_energy_charts_spot_prices,
        landing_esett_imbalance_prices,
        raw_esett_imbalance_prices,
        landing_esett_production_volumes,
        raw_esett_production_volumes,
        landing_elexon_generation,
        raw_elexon_generation,
        landing_open_meteo_weather,
        raw_open_meteo_weather,
        sweden_temp_vs_generation_daily,
    ],
    asset_checks=[
        check_esett_volumes_core_columns_non_null,
        check_elexon_generation_no_duplicates,
    ],
    jobs=[
        energy_charts_daily_job,
        esett_imbalance_daily_job,
        esett_volumes_lagged_job,
    ],
    schedules=[
        energy_charts_daily_schedule,
        esett_imbalance_daily_schedule,
        esett_volumes_lagged_schedule,
    ],
    resources={
        "storage": storage_resource,
        "warehouse": DuckDBWarehouseResource(db_path=f"{data_dir}/warehouse/grid.duckdb"),
        "http_audit": http_audit_resource,
        "energy_charts": EnergyChartsClientResource(http_audit=http_audit_resource),
        "esett": ESettClientResource(http_audit=http_audit_resource),
        "elexon": ElexonClientResource(http_audit=http_audit_resource),
        "open_meteo": OpenMeteoClientResource(http_audit=http_audit_resource),
    },
)
