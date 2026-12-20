import dagster as dg

from grid_platform.assets.energy_charts import (
    landing_energy_charts_spot_prices,
    raw_energy_charts_spot_prices,
)

defs = dg.Definitions(
    assets=[
        landing_energy_charts_spot_prices,
        raw_energy_charts_spot_prices,
    ],
)
