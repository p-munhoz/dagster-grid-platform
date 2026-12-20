import os

import dagster as dg

from grid_platform.assets.energy_charts import (
    landing_energy_charts_spot_prices,
    raw_energy_charts_spot_prices,
)
from grid_platform.assets.esett import (
    landing_esett_imbalance_prices,
    raw_esett_imbalance_prices,
)
from grid_platform.resources.energy_charts import EnergyChartsClientResource
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.scope import RunScopeResource
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource

data_dir = os.getenv("GRID_DATA_DIR", "data")
storage_resource = LocalStorageResource(base_dir=data_dir)
http_audit_resource = HttpAuditResource(storage=storage_resource)

defs = dg.Definitions(
    assets=[
        landing_energy_charts_spot_prices,
        raw_energy_charts_spot_prices,
        landing_esett_imbalance_prices,
        raw_esett_imbalance_prices,
    ],
    resources={
        "run_scope": RunScopeResource(),
        "storage": storage_resource,
        "warehouse": DuckDBWarehouseResource(db_path=f"{data_dir}/warehouse/grid.duckdb"),
        "http_audit": http_audit_resource,
        "energy_charts": EnergyChartsClientResource(http_audit=http_audit_resource),
        "esett": ESettClientResource(http_audit=http_audit_resource),
    },
)
