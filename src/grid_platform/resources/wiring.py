import os
from pathlib import Path
from typing import Any

from dagster_dbt import DbtCliResource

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


def build_storage_resource(data_dir: str | None = None) -> BaseStorageResource:
    resolved_dir = data_dir or os.getenv("GRID_DATA_DIR", "data")
    backend = os.getenv("GRID_STORAGE_BACKEND", "local").lower()
    if backend == "s3":
        return S3StorageResource(
            endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://localhost:8333"),
            bucket=os.getenv("S3_BUCKET", "grid-landing"),
            access_key_id=os.getenv(
                "GRID_LANDING_ACCESS_KEY_ID",
                os.getenv("AWS_ACCESS_KEY_ID", "grid-access-key"),
            ),
            secret_access_key=os.getenv(
                "GRID_LANDING_SECRET_ACCESS_KEY",
                os.getenv("AWS_SECRET_ACCESS_KEY", "grid-secret-key"),
            ),
            region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        )
    return LocalStorageResource(base_dir=resolved_dir)


def build_warehouse_resource(data_dir: str | None = None) -> BaseWarehouseResource:
    resolved_dir = data_dir or os.getenv("GRID_DATA_DIR", "data")
    backend = os.getenv("GRID_WAREHOUSE_BACKEND", "duckdb").lower()
    if backend == "postgres":
        return PostgresWarehouseResource(
            host=os.getenv("PGHOST", "localhost"),
            port=int(os.getenv("PGPORT", "5439")),
            dbname=os.getenv("PGDATABASE", "grid_warehouse"),
            user=os.getenv("PGUSER", "grid"),
            password=os.getenv("PGPASSWORD", "grid"),
        )
    return DuckDBWarehouseResource(db_path=f"{resolved_dir}/warehouse/grid.duckdb")


def build_dbt_resource(data_dir: str | None = None) -> DbtCliResource:
    from grid_platform.assets.dbt import dbt_project

    resolved_dir = data_dir or os.getenv("GRID_DATA_DIR", "data")
    backend = os.getenv("GRID_WAREHOUSE_BACKEND", "duckdb").lower()
    target = "postgres" if backend == "postgres" else "duckdb"
    if target == "duckdb":
        os.environ.setdefault(
            "DBT_DUCKDB_PATH",
            str((Path(resolved_dir) / "warehouse" / "grid.duckdb").resolve()),
        )
    return DbtCliResource(project_dir=dbt_project, target=target)


def build_ingestion_resources() -> dict[str, Any]:
    storage = build_storage_resource()
    warehouse = build_warehouse_resource()
    http_audit = HttpAuditResource(storage=storage)
    return {
        "storage": storage,
        "warehouse": warehouse,
        "http_audit": http_audit,
        "energy_charts": EnergyChartsClientResource(http_audit=http_audit),
        "esett": ESettClientResource(http_audit=http_audit),
        "elexon": ElexonClientResource(http_audit=http_audit),
        "open_meteo": OpenMeteoClientResource(http_audit=http_audit),
        "flaky_feed": FlakyFeedClientResource(
            http_audit=http_audit,
            base_url=os.getenv("FLAKY_FEED_URL", "http://localhost:8001"),
        ),
        "alerts": AlertWebhookResource(
            webhook_url=os.getenv("ALERT_WEBHOOK_URL", "http://localhost:8002/alerts"),
            dagster_ui_url=os.getenv("DAGSTER_UI_URL", "http://localhost:3000"),
            enabled=os.getenv("ALERTS_ENABLED", "true").lower() == "true",
        ),
    }


def build_analytics_resources() -> dict[str, Any]:
    return {
        "warehouse": build_warehouse_resource(),
        "dbt": build_dbt_resource(),
    }
