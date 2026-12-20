from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

import dagster as dg
import duckdb
import pandas as pd
import psycopg
from filelock import FileLock


def _normalize_pg_value(val: Any) -> Any:
    """Convert pandas/numpy scalar types and NaN/NaT into native Python values for psycopg."""
    if val is None or pd.isna(val):
        return None
    if isinstance(val, pd.Timestamp):
        return val.to_pydatetime()
    if hasattr(val, "item"):
        return val.item()
    return val


def _to_pg_placeholders(sql: str) -> str:
    """Translate '?' positional placeholders into psycopg '%s' placeholders."""
    return sql.replace("?", "%s")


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

    @abstractmethod
    def query_df(self, sql: str, params: list[Any] | None = None) -> pd.DataFrame:
        """Execute a read-only SQL query and return a pandas DataFrame."""

    @abstractmethod
    def table_exists(self, schema: str, table: str) -> bool:
        """Return True if schema.table exists; let real database/IO errors propagate."""

    @abstractmethod
    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        """Execute a DDL or write statement (e.g. operational alert logging)."""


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

    def query_df(self, sql: str, params: list[Any] | None = None) -> pd.DataFrame:
        db_file = self.resolved_path()
        if not db_file.exists():
            return pd.DataFrame()
        with FileLock(f"{db_file}.lock"), duckdb.connect(str(db_file), read_only=True) as con:
            return con.execute(sql, params or []).fetchdf()

    def table_exists(self, schema: str, table: str) -> bool:
        db_file = self.resolved_path()
        if not db_file.exists():
            return False
        with FileLock(f"{db_file}.lock"), duckdb.connect(str(db_file), read_only=True) as con:
            row = con.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = ? AND table_name = ? LIMIT 1",
                [schema, table],
            ).fetchone()
            return row is not None

    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        db_file = self.resolved_path()
        db_file.parent.mkdir(parents=True, exist_ok=True)
        with FileLock(f"{db_file}.lock"), duckdb.connect(str(db_file)) as con:
            con.execute(sql, params or [])


class PostgresWarehouseResource(BaseWarehouseResource):
    """PostgreSQL warehouse implementation backed by psycopg3 (no single-writer file lock)."""

    host: str = "localhost"
    port: int = 5439
    dbname: str = "grid_warehouse"
    user: str = "grid"
    password: str = "grid"
    insert_chunk_size: int = 500

    def _conninfo(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.dbname} "
            f"user={self.user} password={self.password}"
        )

    def target_description(self) -> str:
        return f"postgresql://{self.user}@{self.host}:{self.port}/{self.dbname}"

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
        full_table = f"{schema}.{table}"
        column_list = ", ".join(columns)
        pg_where = _to_pg_placeholders(delete_where_sql)
        pg_values = ", ".join(["%s"] * len(columns))
        insert_sql = f"INSERT INTO {full_table} ({column_list}) VALUES ({pg_values})"

        with psycopg.connect(self._conninfo()) as con:
            with con.cursor() as cur:
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
                cur.execute(create_table_sql)

                cur.execute(f"SELECT COUNT(*) FROM {full_table} WHERE {pg_where}", delete_params)
                existing = cur.fetchone()
                rows_deleted = int(existing[0]) if existing else 0

                cur.execute(f"DELETE FROM {full_table} WHERE {pg_where}", delete_params)

                rows_inserted = 0
                ordered_df = df[columns]
                for start_idx in range(0, len(ordered_df), self.insert_chunk_size):
                    chunk = ordered_df.iloc[start_idx : start_idx + self.insert_chunk_size]
                    records = [
                        tuple(_normalize_pg_value(v) for v in row)
                        for row in chunk.itertuples(index=False, name=None)
                    ]
                    cur.executemany(insert_sql, records)
                    rows_inserted += len(records)

                cur.execute(f"SELECT COUNT(*) FROM {full_table}")
                total_row = cur.fetchone()
                total_table_rows = int(total_row[0]) if total_row else 0
            con.commit()

        return {
            "rows_deleted": rows_deleted,
            "rows_inserted": rows_inserted,
            "total_table_rows": total_table_rows,
        }

    def query_df(self, sql: str, params: list[Any] | None = None) -> pd.DataFrame:
        pg_sql = _to_pg_placeholders(sql)
        with psycopg.connect(self._conninfo()) as con, con.cursor() as cur:
            cur.execute(pg_sql, params or [])
            rows = cur.fetchall()
            cols = [desc.name for desc in (cur.description or [])]
        return pd.DataFrame(rows, columns=cols)

    def table_exists(self, schema: str, table: str) -> bool:
        with psycopg.connect(self._conninfo()) as con, con.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = %s AND table_name = %s LIMIT 1",
                [schema, table],
            )
            return cur.fetchone() is not None

    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        pg_sql = _to_pg_placeholders(sql)
        with psycopg.connect(self._conninfo()) as con:
            with con.cursor() as cur:
                cur.execute(pg_sql, params or [])
            con.commit()
