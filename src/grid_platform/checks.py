import dagster as dg

from grid_platform.assets.elexon import raw_elexon_generation
from grid_platform.assets.esett import raw_esett_production_volumes
from grid_platform.resources.warehouse import BaseWarehouseResource

# eSett EXP16 reports different generation mixes per MBA:
# - DK1 reports only 'other' and 'total' (hydro/nuclear/wind are null on every interval).
# - NO1 has no nuclear generation (nuclear is always null).
# - FI and SE3 report hydro, nuclear, wind, and total.
ESETT_REQUIRED_COLUMNS_BY_MBA: dict[str, tuple[str, ...]] = {
    "FI": ("hydro", "nuclear", "wind", "total"),
    "SE3": ("hydro", "nuclear", "wind", "total"),
    "NO1": ("hydro", "wind", "total"),
    "DK1": ("other", "total"),
}
DEFAULT_ESETT_REQUIRED_COLUMNS: tuple[str, ...] = ("total",)


@dg.asset_check(
    asset=raw_esett_production_volumes,
    description=(
        "Audit raw.esett_production_volumes per MBA so zone-specific null conventions "
        "(e.g. DK1 or NO1) do not trigger false failures."
    ),
)
def check_esett_volumes_core_columns_non_null(
    warehouse: BaseWarehouseResource,
) -> dg.AssetCheckResult:
    df = warehouse.query_df(
        """
        SELECT
            mba,
            COUNT(*) AS total_rows,
            SUM(CASE WHEN hydro IS NULL THEN 1 ELSE 0 END) AS null_hydro,
            SUM(CASE WHEN nuclear IS NULL THEN 1 ELSE 0 END) AS null_nuclear,
            SUM(CASE WHEN wind IS NULL THEN 1 ELSE 0 END) AS null_wind,
            SUM(CASE WHEN other IS NULL THEN 1 ELSE 0 END) AS null_other,
            SUM(CASE WHEN total IS NULL THEN 1 ELSE 0 END) AS null_total
        FROM raw.esett_production_volumes
        GROUP BY mba
        ORDER BY mba
        """
    )
    if df.empty:
        return dg.AssetCheckResult(
            passed=False,
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={"reason": "raw.esett_production_volumes is empty"},
        )

    violations: dict[str, dict[str, int]] = {}
    checked_mbas: dict[str, list[str]] = {}
    for row in df.to_dict(orient="records"):
        mba = str(row["mba"])
        required_cols = ESETT_REQUIRED_COLUMNS_BY_MBA.get(mba, DEFAULT_ESETT_REQUIRED_COLUMNS)
        checked_mbas[mba] = list(required_cols)
        mba_nulls = {
            col: int(row[f"null_{col}"])
            for col in required_cols
            if int(row[f"null_{col}"]) > 0
        }
        if mba_nulls:
            violations[mba] = mba_nulls

    return dg.AssetCheckResult(
        passed=len(violations) == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "checked_mbas": dg.MetadataValue.json(checked_mbas),
            "violations": dg.MetadataValue.json(violations),
            "total_rows": int(df["total_rows"].sum()),
        },
    )


@dg.asset_check(
    asset=raw_elexon_generation,
    description="Verify raw.elexon_generation has zero duplicate (date, period, fuel_type) keys.",
)
def check_elexon_generation_no_duplicates(
    warehouse: BaseWarehouseResource,
) -> dg.AssetCheckResult:
    df = warehouse.query_df(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT (settlement_date, settlement_period, fuel_type)) AS distinct_keys
        FROM raw.elexon_generation
        """
    )
    if df.empty or int(df.iloc[0]["total_rows"]) == 0:
        return dg.AssetCheckResult(
            passed=False,
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={"reason": "raw.elexon_generation is empty"},
        )

    total_rows = int(df.iloc[0]["total_rows"])
    distinct_keys = int(df.iloc[0]["distinct_keys"])
    duplicate_rows = total_rows - distinct_keys

    return dg.AssetCheckResult(
        passed=duplicate_rows == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "total_rows": total_rows,
            "distinct_keys": distinct_keys,
            "duplicate_rows": duplicate_rows,
        },
    )
