from datetime import date, timedelta

import dagster as dg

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
from grid_platform.partitions import (
    ENERGY_CHARTS_PARTITIONS,
    ENERGY_CHARTS_ZONES,
    ESETT_MBAS,
    ESETT_PARTITIONS,
)
from grid_platform.resources.warehouse import BaseWarehouseResource

ESETT_VOLUMES_LAG_DAYS = 14
ESETT_VOLUMES_LOOKBACK_WINDOW_DAYS = 7

energy_charts_daily_job = dg.define_asset_job(
    name="energy_charts_daily_job",
    selection=dg.AssetSelection.assets(
        landing_energy_charts_spot_prices,
        raw_energy_charts_spot_prices,
    ),
    tags={
        "api_concurrency_key": "energy_charts",
        "dagster/max_runtime": "600",
        "dagster/retry_strategy": "FROM_FAILURE",
    },
)

esett_imbalance_daily_job = dg.define_asset_job(
    name="esett_imbalance_daily_job",
    selection=dg.AssetSelection.assets(
        landing_esett_imbalance_prices,
        raw_esett_imbalance_prices,
    ),
    tags={
        "api_concurrency_key": "esett",
        "dagster/max_runtime": "600",
        "dagster/retry_strategy": "FROM_FAILURE",
    },
)

esett_volumes_lagged_job = dg.define_asset_job(
    name="esett_volumes_lagged_job",
    selection=dg.AssetSelection.assets(
        landing_esett_production_volumes,
        raw_esett_production_volumes,
    ),
    tags={
        "api_concurrency_key": "esett",
        "dagster/max_runtime": "600",
        "dagster/retry_strategy": "FROM_FAILURE",
    },
)


@dg.schedule(
    job=energy_charts_daily_job,
    cron_schedule="30 14 * * *",
    execution_timezone="Europe/Paris",
    description="Fetch day-ahead D+1 spot prices once European market coupling publishes.",
)
def energy_charts_daily_schedule(
    context: dg.ScheduleEvaluationContext,
) -> list[dg.RunRequest]:
    target_date = context.scheduled_execution_time.date() + timedelta(days=1)
    requests: list[dg.RunRequest] = []
    for zone in ENERGY_CHARTS_ZONES:
        key = ENERGY_CHARTS_PARTITIONS.get_partition_key_from_str(
            f"{zone}|{target_date.isoformat()}"
        )
        requests.append(
            dg.RunRequest(
                run_key=f"energy-charts:{zone}:{target_date.isoformat()}",
                partition_key=key,
            )
        )
    return requests


@dg.schedule(
    job=esett_imbalance_daily_job,
    cron_schedule="15 7 * * *",
    execution_timezone="Europe/Paris",
    description="Fetch previous-day eSett EXP14 imbalance prices across Nordic MBAs.",
)
def esett_imbalance_daily_schedule(
    context: dg.ScheduleEvaluationContext,
) -> list[dg.RunRequest]:
    target_date = context.scheduled_execution_time.date() - timedelta(days=1)
    requests: list[dg.RunRequest] = []
    for mba in ESETT_MBAS:
        key = ESETT_PARTITIONS.get_partition_key_from_str(f"{target_date.isoformat()}|{mba}")
        requests.append(
            dg.RunRequest(
                run_key=f"esett-exp14:{mba}:{target_date.isoformat()}",
                partition_key=key,
            )
        )
    return requests


def _loaded_esett_volume_partitions(
    warehouse: BaseWarehouseResource,
    window_start: date,
    window_end: date,
) -> set[str]:
    """Read raw.esett_production_volumes as source of truth for loaded partitions.

    Only an absent table returns an empty set; connection or corruption errors propagate.
    """
    if not warehouse.table_exists("raw", "esett_production_volumes"):
        return set()
    df = warehouse.query_df(
        "SELECT DISTINCT CAST(delivery_date AS VARCHAR) AS delivery_date, mba "
        "FROM raw.esett_production_volumes "
        "WHERE delivery_date >= ? AND delivery_date <= ?",
        [window_start, window_end],
    )
    if df.empty:
        return set()
    return {f"{str(row['delivery_date'])[:10]}|{row['mba']}" for _, row in df.iterrows()}


@dg.schedule(
    job=esett_volumes_lagged_job,
    cron_schedule="30 7 * * *",
    execution_timezone="Europe/Paris",
    description=(
        "Scan trailing T-14..T-20 window for eSett EXP16 volumes against the warehouse and queue "
        "missing partitions so delayed publications or empty responses catch up automatically."
    ),
)
def esett_volumes_lagged_schedule(
    context: dg.ScheduleEvaluationContext,
    warehouse: BaseWarehouseResource,
) -> list[dg.RunRequest]:
    tick_date = context.scheduled_execution_time.date()
    earliest_partition = date.fromisoformat("2026-01-01")
    window_start = max(
        earliest_partition,
        tick_date - timedelta(days=ESETT_VOLUMES_LAG_DAYS + ESETT_VOLUMES_LOOKBACK_WINDOW_DAYS - 1),
    )
    window_end = tick_date - timedelta(days=ESETT_VOLUMES_LAG_DAYS)
    loaded = _loaded_esett_volume_partitions(warehouse, window_start, window_end)

    requests: list[dg.RunRequest] = []
    for offset in range(
        ESETT_VOLUMES_LAG_DAYS,
        ESETT_VOLUMES_LAG_DAYS + ESETT_VOLUMES_LOOKBACK_WINDOW_DAYS,
    ):
        target_date = tick_date - timedelta(days=offset)
        if target_date < earliest_partition:
            continue
        for mba in ESETT_MBAS:
            key = ESETT_PARTITIONS.get_partition_key_from_str(
                f"{target_date.isoformat()}|{mba}"
            )
            if str(key) in loaded:
                continue
            requests.append(
                dg.RunRequest(
                    run_key=f"esett-exp16:{mba}:{target_date.isoformat()}:tick={tick_date.isoformat()}",
                    partition_key=key,
                )
            )
    return requests
