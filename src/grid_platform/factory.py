from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource


@dataclass(frozen=True)
class SourceSpec:
    """Declarative specification for a standard single-partition landing -> raw ingestion source.

    Use this factory for straightforward JSON/REST sources that fetch one partition per run
    and enforce a single blocking completeness contract before writing to raw.<table_name>.
    Keep bespoke sources (e.g. 14-day chunked backfills or streaming XML) as explicit @asset
    functions rather than overloading the factory with special cases.
    """

    source: str
    dataset: str
    group_name: str
    landing_asset_name: str
    raw_asset_name: str
    partitions_def: dg.PartitionsDefinition
    client_resource_key: str
    table_name: str
    create_table_sql: str
    columns: list[str]
    delete_where_sql: str
    check_name: str
    check_description: str
    resolve_scope: Callable[[dg.AssetExecutionContext], tuple[str, date, list[Any]]]
    fetch_raw: Callable[[dg.AssetExecutionContext, Any], tuple[str, dict[str, Any]]]
    parse_and_validate: Callable[
        [str, dg.AssetExecutionContext, datetime],
        tuple[pd.DataFrame, bool, dict[str, Any]],
    ]
    landing_description: str
    raw_description: str
    table_schema: str = "raw"
    extension: str = "json"
    backfill_policy: dg.BackfillPolicy | None = None
    retry_policy: dg.RetryPolicy | None = None
    pool: str | None = None
    preview_columns: list[str] = field(default_factory=list)


def build_ingestion_assets(
    spec: SourceSpec,
) -> tuple[dg.AssetsDefinition, dg.AssetsDefinition]:
    """Generate a paired (landing_*, raw_*) asset tuple with check-before-write protection."""
    landing_kwargs: dict[str, Any] = {
        "name": spec.landing_asset_name,
        "group_name": spec.group_name,
        "kinds": {"python", spec.extension},
        "partitions_def": spec.partitions_def,
        "required_resource_keys": {"storage", spec.client_resource_key},
        "description": spec.landing_description,
    }
    if spec.backfill_policy is not None:
        landing_kwargs["backfill_policy"] = spec.backfill_policy
    if spec.retry_policy is not None:
        landing_kwargs["retry_policy"] = spec.retry_policy
    if spec.pool is not None:
        landing_kwargs["pool"] = spec.pool

    @dg.asset(**landing_kwargs)
    def _landing_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        storage: BaseStorageResource = context.resources.storage
        client = getattr(context.resources, spec.client_resource_key)
        scope_key, delivery_date, _ = spec.resolve_scope(context)

        raw_body, fetch_meta = spec.fetch_raw(context, client)
        fetched_at_utc = datetime.now(UTC)

        output_uri = storage.write_landing_text(
            source=spec.source,
            dataset=spec.dataset,
            scope_key=scope_key,
            delivery_date=delivery_date,
            raw_body=raw_body,
            fetched_at_utc=fetched_at_utc,
            extension=spec.extension,
        )

        return dg.MaterializeResult(
            metadata={
                "scope_key": scope_key,
                "delivery_date": delivery_date.isoformat(),
                "fetched_at_utc": fetched_at_utc.isoformat(),
                "bytes": len(raw_body.encode("utf-8")),
                "landing_uri": output_uri,
                **fetch_meta,
            }
        )

    raw_kwargs: dict[str, Any] = {
        "name": spec.raw_asset_name,
        "deps": [_landing_asset],
        "group_name": spec.group_name,
        "kinds": {"python", "sql"},
        "partitions_def": spec.partitions_def,
        "required_resource_keys": {"storage", "warehouse"},
        "output_required": False,
        "check_specs": [
            dg.AssetCheckSpec(
                name=spec.check_name,
                asset=spec.raw_asset_name,
                blocking=True,
                description=spec.check_description,
            )
        ],
        "description": spec.raw_description,
    }
    if spec.backfill_policy is not None:
        raw_kwargs["backfill_policy"] = spec.backfill_policy

    @dg.asset(**raw_kwargs)
    def _raw_asset(
        context: dg.AssetExecutionContext,
        config: LoadConfig,
    ) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult]:
        storage: BaseStorageResource = context.resources.storage
        warehouse: BaseWarehouseResource = context.resources.warehouse
        scope_key, delivery_date, delete_params = spec.resolve_scope(context)

        landing_name, fetched_at_utc, raw_text = storage.read_latest_landing_text(
            spec.source,
            spec.dataset,
            scope_key,
            delivery_date,
            extension=spec.extension,
        )

        df, contract_passed, check_meta = spec.parse_and_validate(
            raw_text, context, fetched_at_utc
        )

        stats: dict[str, Any] = {
            "rows_deleted": 0,
            "rows_inserted": 0,
            "total_table_rows": None,
        }
        if contract_passed:
            stats = warehouse.replace_slice(
                schema=spec.table_schema,
                table=spec.table_name,
                create_table_sql=spec.create_table_sql,
                delete_where_sql=spec.delete_where_sql,
                delete_params=delete_params,
                columns=spec.columns,
                df=df,
            )
        else:
            context.log.error(
                f"Blocking contract '{spec.check_name}' failed for {spec.raw_asset_name} "
                f"({scope_key}, {delivery_date.isoformat()}); skipped warehouse write."
            )

        preview_cols = spec.preview_columns or spec.columns
        preview_md = (
            df[preview_cols].head(config.preview_rows).to_markdown(index=False)
            if not df.empty
            else "_No valid rows parsed._"
        )

        check_result = dg.AssetCheckResult(
            check_name=spec.check_name,
            passed=contract_passed,
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={
                "warehouse_written": contract_passed,
                **check_meta,
            },
        )
        if not contract_passed:
            # Omit MaterializeResult so failed partitions are never marked materialized in Dagster.
            yield check_result
            return

        yield dg.MaterializeResult(
            metadata={
                "scope_key": scope_key,
                "delivery_date": delivery_date.isoformat(),
                "source_landing_file": landing_name,
                "row_count": len(df),
                "warehouse_written": contract_passed,
                **check_meta,
                **stats,
                "warehouse_target": warehouse.target_description(),
                "preview": dg.MetadataValue.md(preview_md),
            },
            check_results=[check_result],
        )

    return _landing_asset, _raw_asset
