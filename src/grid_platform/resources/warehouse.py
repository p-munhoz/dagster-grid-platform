from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

import dagster as dg
import duckdb
import pandas as pd
from filelock import FileLock


class BaseWarehouseResource(dg.ConfigurableResource, ABC):
    """Warehouse-agnostic contract shared by DuckDB (Parts 1-4) and PostgreSQL (Parts 5-9)."""

    @abstractmethod
    def target_description(self) -> str:
        """Human-readable target URI or path for Dagster metadata."""

    @abstractmethod
    def replace_slice(
        self,
        schema: str,
        table: str,
        create_table_sql: str,
        delete_where_sql: str,
        delete_params: list[Any],
        columns: list[str],
        df: pd.DataFrame,
    ) -> dict[str, int]:
        """Atomically replace a slice of rows using DELETE + chunked INSERT."""


class DuckDBWarehouseResource(BaseWarehouseResource):
    """DuckDB implementation with FileLock serialization across multiprocess steps."""

    db_path: str = "data/warehouse/grid.duckdb"
    insert_chunk_size: int = 500

    def resolved_path(self) -> Path:
        return Path(self.db_path).resolve()

    def target_description(self) -> str:
        return str(self.resolved_path())

    def replace_slice(
        self,
        schema: str,
        table: str,
        create_table_sql: str,
        delete_where_sql: str,
        delete_params: list[Any],
        columns: list[str],
        df: pd.DataFrame,
    ) -> dict[str, int]:
        db_file = self.resolved_path()
        db_file.parent.mkdir(parents=True, exist_ok=True)
        full_table = f"{schema}.{table}"
        column_list = ", ".join(columns)

        with FileLock(f"{db_file}.lock"), duckdb.connect(str(db_file)) as con:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            con.execute(create_table_sql)

            con.execute("BEGIN TRANSACTION")
            try:
                existing_row = con.execute(
                    f"SELECT COUNT(*) FROM {full_table} WHERE {delete_where_sql}",
                    delete_params,
                ).fetchone()
                rows_deleted = int(existing_row[0]) if existing_row else 0

                con.execute(
                    f"DELETE FROM {full_table} WHERE {delete_where_sql}",
                    delete_params,
                )

                rows_inserted = 0
                for start_idx in range(0, len(df), self.insert_chunk_size):
                    chunk = df.iloc[start_idx : start_idx + self.insert_chunk_size]
                    con.register("chunk_df", chunk)
                    con.execute(
                        f"""
                        INSERT INTO {full_table} ({column_list})
                        SELECT {column_list}
                        FROM chunk_df
                        """
                    )
                    con.unregister("chunk_df")
                    rows_inserted += len(chunk)

                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise

            total_row = con.execute(f"SELECT COUNT(*) FROM {full_table}").fetchone()
            total_table_rows = int(total_row[0]) if total_row else 0

        return {
            "rows_deleted": rows_deleted,
            "rows_inserted": rows_inserted,
            "total_table_rows": total_table_rows,
        }
