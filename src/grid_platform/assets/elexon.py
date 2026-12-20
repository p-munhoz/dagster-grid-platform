import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import BinaryIO

import dagster as dg
import pandas as pd

from grid_platform.config import LoadConfig
from grid_platform.partitions import DAILY_PARTITIONS
from grid_platform.resources.elexon import ElexonClientResource
from grid_platform.resources.storage import BaseStorageResource
from grid_platform.resources.warehouse import BaseWarehouseResource
from grid_platform.settings import expected_gb_settlement_periods

SOURCE_NAME = "elexon"
DATASET_NAME = "fuelhh"
SCOPE_KEY = "country=GB"

CREATE_ELEXON_SQL = """
CREATE TABLE IF NOT EXISTS raw.elexon_generation (
    settlement_date DATE NOT NULL,
    settlement_period INTEGER NOT NULL,
    start_time_utc TIMESTAMPTZ NOT NULL,
    fuel_type VARCHAR NOT NULL,
    generation_mw DOUBLE PRECISION,
    publish_time_utc TIMESTAMPTZ,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (settlement_date, settlement_period, fuel_type)
)
"""

ELEXON_COLUMNS = [
    "settlement_date",
    "settlement_period",
    "start_time_utc",
    "fuel_type",
    "generation_mw",
    "publish_time_utc",
    "ingested_at_utc",
]


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", maxsplit=1)[-1]


def _child_text(elem: ET.Element, name: str) -> str | None:
    for child in elem:
        if _local_tag(child.tag) == name:
            return child.text
    return None


def iter_elexon_fuelhh_chunks(
    xml_stream: BinaryIO,
    fetched_at_utc: datetime,
    chunk_size: int = 250,
) -> Iterator[list[dict]]:
    """Incrementally parse Elexon FUELHH XML with bounded ElementTree DOM memory.

    Both elem.clear() and parent.remove(elem) are required: clearing a child without
    detaching it from its <Data> parent leaves empty element shells in memory.
    """
    data_parent: ET.Element | None = None
    batch: list[dict] = []

    for event, elem in ET.iterparse(xml_stream, events=("start", "end")):
        tag = _local_tag(elem.tag)
        if event == "start" and tag == "Data":
            data_parent = elem
            continue

        if event == "end" and tag == "AugmentedOutturnData":
            settlement_date_str = _child_text(elem, "SettlementDate")
            settlement_period_str = _child_text(elem, "SettlementPeriod")
            start_time_str = _child_text(elem, "StartTime")
            fuel_type = _child_text(elem, "FuelType")
            generation_str = _child_text(elem, "Generation")
            publish_time_str = _child_text(elem, "PublishTime")

            if settlement_date_str and settlement_period_str and start_time_str and fuel_type:
                batch.append(
                    {
                        "settlement_date": date.fromisoformat(settlement_date_str),
                        "settlement_period": int(settlement_period_str),
                        "start_time_utc": pd.Timestamp(start_time_str).tz_convert("UTC"),
                        "fuel_type": fuel_type,
                        "generation_mw": float(generation_str)
                        if generation_str not in (None, "")
                        else None,
                        "publish_time_utc": (
                            pd.Timestamp(publish_time_str).tz_convert("UTC")
                            if publish_time_str
                            else pd.NaT
                        ),
                        "ingested_at_utc": pd.Timestamp(fetched_at_utc),
                    }
                )

            elem.clear()
            if data_parent is not None:
                data_parent.remove(elem)

            if len(batch) >= chunk_size:
                yield batch
                batch = []

    if batch:
        yield batch


@dg.asset(
    group_name="elexon",
    kinds={"python", "xml"},
    partitions_def=DAILY_PARTITIONS,
    pool="elexon",
    description="Verbatim Elexon BMRS FUELHH XML archived with a UTC fetch timestamp.",
)
def landing_elexon_generation(
    context: dg.AssetExecutionContext,
    storage: BaseStorageResource,
    elexon: ElexonClientResource,
) -> dg.MaterializeResult:
    settlement_date = date.fromisoformat(context.partition_key)
    context.log.info(f"Fetching Elexon BMRS FUELHH XML for {settlement_date.isoformat()}")

    raw_xml = elexon.fetch_fuelhh_xml_raw(
        settlement_date=settlement_date.isoformat(),
        run_id=context.run.run_id,
        job_name=context.job_name,
    )
    fetched_at_utc = datetime.now(UTC)

    output_uri = storage.write_landing_text(
        source=SOURCE_NAME,
        dataset=DATASET_NAME,
        scope_key=SCOPE_KEY,
        delivery_date=settlement_date,
        raw_body=raw_xml,
        fetched_at_utc=fetched_at_utc,
        extension="xml",
    )

    return dg.MaterializeResult(
        metadata={
            "settlement_date": settlement_date.isoformat(),
            "fetched_at_utc": fetched_at_utc.isoformat(),
            "bytes": len(raw_xml.encode("utf-8")),
            "landing_uri": output_uri,
        }
    )


@dg.asset(
    deps=[landing_elexon_generation],
    group_name="elexon",
    kinds={"python", "sql"},
    partitions_def=DAILY_PARTITIONS,
    output_required=False,
    check_specs=[
        dg.AssetCheckSpec(
            name="elexon_generation_contract",
            asset="raw_elexon_generation",
            blocking=True,
            description=(
                "Verify every expected GB settlement period (46, 48, or 50 in Europe/London) "
                "is present before updating raw.elexon_generation."
            ),
        ),
        dg.AssetCheckSpec(
            name="elexon_generation_no_null_mw",
            asset="raw_elexon_generation",
            blocking=False,
            description="Warn when any Elexon generation record carries a null generation_mw.",
        ),
    ],
    description=(
        "Incrementally parse Elexon FUELHH landing XML with bounded DOM memory, validate "
        "period completeness inline, and load raw.elexon_generation."
    ),
)
def raw_elexon_generation(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    storage: BaseStorageResource,
    warehouse: BaseWarehouseResource,
) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult]:
    settlement_date = date.fromisoformat(context.partition_key)
    chunk_frames: list[pd.DataFrame] = []
    chunks_read = 0

    with storage.open_latest_landing_stream(
        SOURCE_NAME, DATASET_NAME, SCOPE_KEY, settlement_date, extension="xml"
    ) as (landing_name, fetched_at_utc, xml_stream):
        for chunk in iter_elexon_fuelhh_chunks(xml_stream, fetched_at_utc, chunk_size=250):
            chunk_frames.append(pd.DataFrame(chunk))
            chunks_read += 1

    if chunk_frames:
        df = pd.concat(chunk_frames, ignore_index=True)
        df = df.loc[df["settlement_date"] == settlement_date].copy()
        df = (
            df.sort_values(
                ["settlement_date", "settlement_period", "fuel_type", "publish_time_utc"]
            )
            .drop_duplicates(
                subset=["settlement_date", "settlement_period", "fuel_type"],
                keep="last",
            )
            .reset_index(drop=True)
        )
    else:
        df = pd.DataFrame(columns=ELEXON_COLUMNS)

    row_count = len(df)
    expected_period_count = expected_gb_settlement_periods(settlement_date)
    expected_periods = set(range(1, expected_period_count + 1))
    observed_periods = set(df["settlement_period"].astype(int).tolist()) if row_count else set()
    missing_periods = sorted(expected_periods - observed_periods)
    unexpected_periods = sorted(observed_periods - expected_periods)
    null_mw = int(df["generation_mw"].isna().sum()) if row_count else 0

    contract_passed = row_count > 0 and not missing_periods and not unexpected_periods

    stats = {"rows_deleted": 0, "rows_inserted": 0, "total_table_rows": None}
    if contract_passed:
        stats = warehouse.replace_slice(
            schema="raw",
            table="elexon_generation",
            create_table_sql=CREATE_ELEXON_SQL,
            delete_where_sql="settlement_date = ?",
            delete_params=[settlement_date],
            columns=ELEXON_COLUMNS,
            df=df,
        )
    else:
        context.log.error(
            f"Blocking Elexon contract failed for {settlement_date.isoformat()} "
            f"(rows={row_count}, missing_periods={len(missing_periods)}, "
            f"unexpected_periods={len(unexpected_periods)}); skipped warehouse write."
        )

    fuel_types_count = int(df["fuel_type"].nunique()) if row_count else 0
    non_null_mw = df["generation_mw"].dropna() if row_count else pd.Series(dtype="float64")
    min_mw = float(non_null_mw.min()) if not non_null_mw.empty else None
    max_mw = float(non_null_mw.max()) if not non_null_mw.empty else None
    preview_md = (
        df[
            [
                "settlement_date",
                "settlement_period",
                "fuel_type",
                "generation_mw",
            ]
        ]
        .head(config.preview_rows)
        .to_markdown(index=False)
        if row_count
        else "_No valid Elexon rows parsed._"
    )

    check_results = [
        dg.AssetCheckResult(
            check_name="elexon_generation_contract",
            passed=contract_passed,
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={
                "row_count": row_count,
                "expected_periods": expected_period_count,
                "observed_periods": len(observed_periods),
                "missing_periods": dg.MetadataValue.json(missing_periods),
                "unexpected_periods": dg.MetadataValue.json(unexpected_periods),
                "warehouse_written": contract_passed,
            },
        ),
        dg.AssetCheckResult(
            check_name="elexon_generation_no_null_mw",
            passed=null_mw == 0,
            severity=dg.AssetCheckSeverity.WARN,
            metadata={"null_generation_mw": null_mw},
        ),
    ]
    if not contract_passed:
        yield from check_results
        return

    yield dg.MaterializeResult(
        metadata={
            "settlement_date": settlement_date.isoformat(),
            "source_landing_file": landing_name,
            "xml_chunks_read": chunks_read,
            "row_count": row_count,
            "expected_periods": expected_period_count,
            "observed_periods": len(observed_periods),
            "fuel_types_count": fuel_types_count,
            "null_generation_mw": null_mw,
            "min_generation_mw": min_mw,
            "max_generation_mw": max_mw,
            "warehouse_written": contract_passed,
            **stats,
            "warehouse_target": warehouse.target_description(),
            "preview": dg.MetadataValue.md(preview_md),
        },
        check_results=check_results,
    )
