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
from grid_platform.assets.flaky_feed import (
    landing_flaky_forecast,
    raw_flaky_forecast,
)
from grid_platform.assets.open_meteo import (
    landing_open_meteo_weather,
    raw_open_meteo_weather,
)
from grid_platform.checks import (
    check_elexon_generation_no_duplicates,
    check_esett_volumes_core_columns_non_null,
)
from grid_platform.resources.alerts import AlertWebhookResource
from grid_platform.resources.elexon import ElexonClientResource
from grid_platform.resources.energy_charts import EnergyChartsClientResource
from grid_platform.resources.esett import ESettClientResource
from grid_platform.resources.flaky_feed import FlakyFeedClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.open_meteo import OpenMeteoClientResource
from grid_platform.resources.storage import (
    BaseStorageResource,
    LocalStorageResource,
    S3StorageResource,
)
from grid_platform.resources.warehouse import (
    BaseWarehouseResource,
    DuckDBWarehouseResource,
    PostgresWarehouseResource,
)
from grid_platform.schedules import (
    energy_charts_daily_job,
    energy_charts_daily_schedule,
    esett_imbalance_daily_job,
    esett_imbalance_daily_schedule,
    esett_volumes_lagged_job,
    esett_volumes_lagged_schedule,
)
from grid_platform.sensors import (
    flaky_feed_db_sensor,
    flaky_feed_fallback_sensor,
    flaky_feed_ingestion_job,
    open_meteo_fallback_job,
    pipeline_failure_alert_sensor,
)


def _build_storage_resource(data_dir: str) -> BaseStorageResource:
    backend = os.getenv("GRID_STORAGE_BACKEND", "local").lower()
    if backend == "s3":
        return S3StorageResource(
            endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://localhost:8333"),
            bucket=os.getenv("S3_BUCKET", "grid-landing"),
            access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "grid-access-key"),
            secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "grid-secret-key"),
            region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        )
    return LocalStorageResource(base_dir=data_dir)


def _build_warehouse_resource(data_dir: str) -> BaseWarehouseResource:
    backend = os.getenv("GRID_WAREHOUSE_BACKEND", "duckdb").lower()
    if backend == "postgres":
        return PostgresWarehouseResource(
            host=os.getenv("PGHOST", "localhost"),
            port=int(os.getenv("PGPORT", "5439")),
            dbname=os.getenv("PGDATABASE", "grid_warehouse"),
            user=os.getenv("PGUSER", "grid"),
            password=os.getenv("PGPASSWORD", "grid"),
        )
    return DuckDBWarehouseResource(db_path=f"{data_dir}/warehouse/grid.duckdb")


data_dir = os.getenv("GRID_DATA_DIR", "data")
storage_resource = _build_storage_resource(data_dir)
warehouse_resource = _build_warehouse_resource(data_dir)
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
        landing_flaky_forecast,
        raw_flaky_forecast,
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
        flaky_feed_ingestion_job,
        open_meteo_fallback_job,
    ],
    schedules=[
        energy_charts_daily_schedule,
        esett_imbalance_daily_schedule,
        esett_volumes_lagged_schedule,
    ],
    sensors=[
        flaky_feed_db_sensor,
        pipeline_failure_alert_sensor,
        flaky_feed_fallback_sensor,
    ],
    resources={
        "storage": storage_resource,
        "warehouse": warehouse_resource,
        "http_audit": http_audit_resource,
        "energy_charts": EnergyChartsClientResource(http_audit=http_audit_resource),
        "esett": ESettClientResource(http_audit=http_audit_resource),
        "elexon": ElexonClientResource(http_audit=http_audit_resource),
        "open_meteo": OpenMeteoClientResource(http_audit=http_audit_resource),
        "flaky_feed": FlakyFeedClientResource(
            http_audit=http_audit_resource,
            base_url=os.getenv("FLAKY_FEED_URL", "http://localhost:8001"),
        ),
        "alerts": AlertWebhookResource(
            webhook_url=os.getenv("ALERT_WEBHOOK_URL", "http://localhost:8002/alerts"),
            dagster_ui_url=os.getenv("DAGSTER_UI_URL", "http://localhost:3000"),
            enabled=os.getenv("ALERTS_ENABLED", "true").lower() == "true",
        ),
    },
)
