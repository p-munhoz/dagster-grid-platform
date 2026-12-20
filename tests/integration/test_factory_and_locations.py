from datetime import date, datetime
from pathlib import Path

import dagster as dg
import duckdb
import pandas as pd
import pytest

from grid_platform.definitions import defs as merged_defs
from grid_platform.definitions import get_code_locations
from grid_platform.discovery import validate_code_locations
from grid_platform.factory import SourceSpec, build_ingestion_assets
from grid_platform.locations.grid_analytics import defs as analytics_defs
from grid_platform.locations.market_ingestion import defs as ingestion_defs
from grid_platform.partitions import DAILY_PARTITIONS
from grid_platform.resources.storage import LocalStorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource


def test_asset_factory_generates_working_check_before_write_pipeline(tmp_path: Path) -> None:
    class _DummyClient(dg.ConfigurableResource):
        payloads: list[str]

        def fetch(self) -> str:
            return self.payloads.pop(0)

    def _parse(
        raw_text: str,
        context: dg.AssetExecutionContext,
        fetched_at_utc: datetime,
    ) -> tuple[pd.DataFrame, bool, dict]:
        val = int(raw_text)
        if val <= 0:
            return pd.DataFrame(columns=["delivery_date", "metric"]), False, {"metric": val}
        df = pd.DataFrame(
            [{"delivery_date": date.fromisoformat(context.partition_key), "metric": val}]
        )
        return df, True, {"metric": val}

    spec = SourceSpec(
        source="demo",
        dataset="metrics",
        group_name="demo",
        landing_asset_name="landing_demo_metric",
        raw_asset_name="raw_demo_metric",
        partitions_def=DAILY_PARTITIONS,
        client_resource_key="demo_client",
        table_name="demo_metrics",
        create_table_sql=(
            "CREATE TABLE IF NOT EXISTS raw.demo_metrics "
            "(delivery_date DATE PRIMARY KEY, metric INTEGER NOT NULL)"
        ),
        columns=["delivery_date", "metric"],
        delete_where_sql="delivery_date = ?",
        check_name="demo_metric_positive",
        check_description="Metric must be positive.",
        resolve_scope=lambda ctx: (
            "site=demo",
            date.fromisoformat(ctx.partition_key),
            [date.fromisoformat(ctx.partition_key)],
        ),
        fetch_raw=lambda ctx, client: (client.fetch(), {"source": "demo"}),
        parse_and_validate=_parse,
        landing_description="Demo landing",
        raw_description="Demo raw",
    )

    landing_asset, raw_asset = build_ingestion_assets(spec)
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))

    # First run succeeds with metric=42; second run fails blocking check (metric=0) and keeps 42.
    assert dg.materialize(
        [landing_asset, raw_asset],
        resources={
            "storage": storage,
            "warehouse": warehouse,
            "demo_client": _DummyClient(payloads=["42"]),
        },
        partition_key="2026-12-06",
    ).success

    failed = dg.materialize(
        [landing_asset, raw_asset],
        resources={
            "storage": storage,
            "warehouse": warehouse,
            "demo_client": _DummyClient(payloads=["0"]),
        },
        partition_key="2026-12-06",
        raise_on_error=False,
    )
    assert not failed.success

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        metric = con.execute("SELECT metric FROM raw.demo_metrics").fetchone()[0]
    assert metric == 42


def test_code_locations_auto_discovery_and_isolation() -> None:
    owned = validate_code_locations(get_code_locations())

    # market_ingestion owns all 6 landing + 6 raw assets (12 total).
    assert len(owned["market_ingestion"]) == 12
    assert owned["grid_analytics"] == {
        dg.AssetKey("sweden_temp_vs_generation_daily"),
        dg.AssetKey("stg_energy_charts_spot_prices"),
        dg.AssetKey("stg_esett_imbalance_prices"),
        dg.AssetKey("stg_esett_production_volumes"),
        dg.AssetKey("stg_open_meteo_weather"),
        dg.AssetKey("mart_european_grid_daily"),
    }

    # grid_analytics only wires warehouse + dbt (no API clients or S3 storage needed).
    assert set((analytics_defs.resources or {}).keys()) == {"warehouse", "dbt"}

    # Every code location and the merged convenience Definitions resolve cleanly.
    ingestion_defs.resolve_all_job_defs()
    analytics_defs.resolve_all_job_defs()
    merged_defs.resolve_all_job_defs()

    # Cross-location lineage is intact in the merged asset graph.
    graph = merged_defs.resolve_asset_graph()
    parents = graph.get(dg.AssetKey("sweden_temp_vs_generation_daily")).parent_keys
    assert parents == {
        dg.AssetKey("raw_open_meteo_weather"),
        dg.AssetKey("raw_esett_production_volumes"),
    }


def test_validate_code_locations_rejects_duplicates_and_unresolved_deps() -> None:
    @dg.asset
    def shared_asset() -> None:
        return None

    with pytest.raises(ValueError, match="Duplicate AssetKey 'shared_asset'"):
        validate_code_locations(
            {
                "loc_a": dg.Definitions(assets=[shared_asset]),
                "loc_b": dg.Definitions(assets=[shared_asset]),
            }
        )

    @dg.asset(deps=[dg.AssetKey("nonexistent_upstream")])
    def orphan_downstream() -> None:
        return None

    with pytest.raises(ValueError, match="unresolved AssetKey\\(s\\): nonexistent_upstream"):
        validate_code_locations(
            {
                "loc_a": dg.Definitions(assets=[shared_asset]),
                "loc_b": dg.Definitions(assets=[orphan_downstream]),
            }
        )
