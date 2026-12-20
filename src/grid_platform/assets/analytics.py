from datetime import UTC, date, datetime

import dagster as dg
import pandas as pd

from grid_platform.partitions import DAILY_PARTITIONS
from grid_platform.resources.warehouse import BaseWarehouseResource

# Reference upstream ingestion assets by AssetKey (not Python function import) so the
# grid_analytics code location stays decoupled from market_ingestion across gRPC boundaries.
UPSTREAM_WEATHER_KEY = dg.AssetKey("raw_open_meteo_weather")
UPSTREAM_VOLUMES_KEY = dg.AssetKey("raw_esett_production_volumes")

CREATE_ANALYTICS_SQL = """
CREATE TABLE IF NOT EXISTS analytics.sweden_temp_vs_generation_daily (
    delivery_date DATE PRIMARY KEY,
    matched_hours INTEGER NOT NULL,
    avg_temperature_2m_c DOUBLE PRECISION,
    min_temperature_2m_c DOUBLE PRECISION,
    avg_total_generation_mw DOUBLE PRECISION,
    peak_total_generation_mw DOUBLE PRECISION,
    temp_generation_corr DOUBLE PRECISION,
    computed_at_utc TIMESTAMPTZ NOT NULL
)
"""

ANALYTICS_COLUMNS = [
    "delivery_date",
    "matched_hours",
    "avg_temperature_2m_c",
    "min_temperature_2m_c",
    "avg_total_generation_mw",
    "peak_total_generation_mw",
    "temp_generation_corr",
    "computed_at_utc",
]


@dg.op(ins={"weather_ready": dg.In(dg.Nothing)})
def load_stockholm_hourly_weather(
    context: dg.OpExecutionContext,
    warehouse: BaseWarehouseResource,
) -> pd.DataFrame:
    delivery_date = date.fromisoformat(context.partition_key)
    df = warehouse.query_df(
        """
        SELECT
            DATE_TRUNC('hour', timestamp_utc) AS hour_utc,
            temperature_2m_c,
            surface_pressure_hpa
        FROM raw.open_meteo_hourly_weather
        WHERE site = 'stockholm' AND delivery_date = ?
        ORDER BY hour_utc
        """,
        [delivery_date],
    )
    if df.empty:
        raise ValueError(
            f"No Stockholm weather rows in raw.open_meteo_hourly_weather for "
            f"{delivery_date.isoformat()}"
        )
    df["hour_utc"] = pd.to_datetime(df["hour_utc"], utc=True)
    return df


@dg.op(ins={"volumes_ready": dg.In(dg.Nothing)})
def aggregate_se3_hourly_generation(
    context: dg.OpExecutionContext,
    warehouse: BaseWarehouseResource,
) -> pd.DataFrame:
    delivery_date = date.fromisoformat(context.partition_key)
    df = warehouse.query_df(
        """
        SELECT
            DATE_TRUNC('hour', timestamp_utc) AS hour_utc,
            AVG(total) AS total_mw
        FROM raw.esett_production_volumes
        WHERE mba = 'SE3' AND delivery_date = ?
        GROUP BY DATE_TRUNC('hour', timestamp_utc)
        ORDER BY hour_utc
        """,
        [delivery_date],
    )
    if df.empty:
        raise ValueError(
            f"No Sweden SE3 EXP16 rows in raw.esett_production_volumes for "
            f"{delivery_date.isoformat()}"
        )
    df["hour_utc"] = pd.to_datetime(df["hour_utc"], utc=True)
    return df


@dg.op
def compute_and_store_temp_generation_summary(
    context: dg.OpExecutionContext,
    warehouse: BaseWarehouseResource,
    weather_df: pd.DataFrame,
    generation_df: pd.DataFrame,
) -> dg.MaterializeResult:
    delivery_date = date.fromisoformat(context.partition_key)
    joined = pd.merge(weather_df, generation_df, on="hour_utc", how="inner")
    if joined.empty:
        raise ValueError(
            f"Zero overlapping hours between Stockholm weather and Sweden SE3 EXP16 on "
            f"{delivery_date.isoformat()}"
        )

    avg_temp_c = float(joined["temperature_2m_c"].mean())
    min_temp_c = float(joined["temperature_2m_c"].min())
    avg_total_mw = float(joined["total_mw"].mean())
    peak_total_mw = float(joined["total_mw"].max())
    corr_val = joined["temperature_2m_c"].corr(joined["total_mw"])
    corr_float = float(corr_val) if pd.notna(corr_val) else None

    summary_df = pd.DataFrame(
        [
            {
                "delivery_date": delivery_date,
                "matched_hours": len(joined),
                "avg_temperature_2m_c": round(avg_temp_c, 2),
                "min_temperature_2m_c": round(min_temp_c, 2),
                "avg_total_generation_mw": round(avg_total_mw, 2),
                "peak_total_generation_mw": round(peak_total_mw, 2),
                "temp_generation_corr": (
                    round(corr_float, 4) if corr_float is not None else None
                ),
                "computed_at_utc": pd.Timestamp(datetime.now(UTC)),
            }
        ]
    )

    stats = warehouse.replace_slice(
        schema="analytics",
        table="sweden_temp_vs_generation_daily",
        create_table_sql=CREATE_ANALYTICS_SQL,
        delete_where_sql="delivery_date = ?",
        delete_params=[delivery_date],
        columns=ANALYTICS_COLUMNS,
        df=summary_df,
    )

    return dg.MaterializeResult(
        metadata={
            "delivery_date": delivery_date.isoformat(),
            "matched_hours": len(joined),
            "avg_temperature_2m_c": round(avg_temp_c, 2),
            "min_temperature_2m_c": round(min_temp_c, 2),
            "avg_total_generation_mw": round(avg_total_mw, 2),
            "peak_total_generation_mw": round(peak_total_mw, 2),
            "temp_generation_corr": (
                round(corr_float, 4) if corr_float is not None else None
            ),
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(summary_df.to_markdown(index=False)),
        }
    )


@dg.graph_asset(
    group_name="analytics",
    kinds={"python", "sql"},
    partitions_def=DAILY_PARTITIONS,
    ins={
        "weather_ready": dg.AssetIn(
            key=UPSTREAM_WEATHER_KEY,
            dagster_type=dg.Nothing,
            partition_mapping=dg.MultiToSingleDimensionPartitionMapping(
                partition_dimension_name="date"
            ),
        ),
        "volumes_ready": dg.AssetIn(
            key=UPSTREAM_VOLUMES_KEY,
            dagster_type=dg.Nothing,
            partition_mapping=dg.MultiToSingleDimensionPartitionMapping(
                partition_dimension_name="date"
            ),
        ),
    },
    description=(
        "Join Stockholm hourly temperature with Sweden SE3 15-min EXP16 total grid generation "
        "into analytics.sweden_temp_vs_generation_daily."
    ),
)
def sweden_temp_vs_generation_daily(weather_ready, volumes_ready):
    weather_df = load_stockholm_hourly_weather(weather_ready=weather_ready)
    generation_df = aggregate_se3_hourly_generation(volumes_ready=volumes_ready)
    return compute_and_store_temp_generation_summary(weather_df, generation_df)
