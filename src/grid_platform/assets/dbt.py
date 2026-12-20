from collections.abc import Mapping
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)

DBT_PROJECT_DIR = Path(__file__).resolve().parents[3] / "dbt_grid"

# Explicit bridge from dbt source('raw', <table>) to market_ingestion's Python AssetKeys.
SOURCE_TABLE_TO_ASSET_KEY: dict[str, dg.AssetKey] = {
    "energy_charts_spot_prices": dg.AssetKey("raw_energy_charts_spot_prices"),
    "esett_imbalance_prices": dg.AssetKey("raw_esett_imbalance_prices"),
    "esett_production_volumes": dg.AssetKey("raw_esett_production_volumes"),
    "open_meteo_hourly_weather": dg.AssetKey("raw_open_meteo_weather"),
}

dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    profiles_dir=DBT_PROJECT_DIR,
)
dbt_project.prepare_if_dev()
if not dbt_project.manifest_path.exists():
    dbt_project.preparer.prepare(dbt_project)


class GridDbtTranslator(DagsterDbtTranslator):
    """Maps dbt raw sources to market_ingestion AssetKeys and enables Declarative Automation."""

    def __init__(self) -> None:
        super().__init__(
            settings=DagsterDbtTranslatorSettings(
                enable_asset_checks=True,
                enable_code_references=True,
            )
        )

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        resource_type = dbt_resource_props.get("resource_type")
        name = str(dbt_resource_props["name"])
        if resource_type == "source" and dbt_resource_props.get("source_name") == "raw":
            if name not in SOURCE_TABLE_TO_ASSET_KEY:
                raise ValueError(
                    f"Unmapped dbt raw source '{name}'. Add it to SOURCE_TABLE_TO_ASSET_KEY."
                )
            return SOURCE_TABLE_TO_ASSET_KEY[name]
        return dg.AssetKey(name)

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        fqn = dbt_resource_props.get("fqn", [])
        if "staging" in fqn:
            return "dbt_staging"
        if "marts" in fqn:
            return "dbt_marts"
        return "dbt"

    def get_automation_condition(
        self, dbt_resource_props: Mapping[str, Any]
    ) -> dg.AutomationCondition | None:
        if dbt_resource_props.get("resource_type") != "model":
            return None
        fqn = dbt_resource_props.get("fqn", [])
        if "staging" in fqn:
            # Staging views depend on partitioned raw_* assets (starting 2026-01-01):
            # drop ~any_deps_missing() so a single fresh partition triggers staging.
            return dg.AutomationCondition.eager().without(
                ~dg.AutomationCondition.any_deps_missing()
            )
        # Marts depend only on unpartitioned staging views: plain eager() waits until
        # all four staging models exist instead of failing on missing upstream views.
        return dg.AutomationCondition.eager()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=GridDbtTranslator(),
    project=dbt_project,
)
def grid_dbt_assets(
    context: dg.AssetExecutionContext,
    dbt: DbtCliResource,
):
    yield from dbt.cli(["build"], context=context).stream()
