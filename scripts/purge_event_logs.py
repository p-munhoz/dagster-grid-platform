"""Operational maintenance: archive and batch-purge aged Dagster PostgreSQL event_logs.

Dry-run by default. Pass --apply to delete old non-asset-materialization log rows in
bounded batches so PostgreSQL never holds a long table lock during production hours.

Because Dagster's compute_logs manager (S3/Azure Blob/GCS) only offloads step stdout/stderr
and NOT the PostgreSQL event_logs table, pass --archive-s3-prefix and/or --archive-dir to
write each batch as gzip-compressed JSONL before executing DELETE. If archiving fails, no
rows are deleted.

After large purges, reclaim disk bloat with VACUUM (ANALYZE) event_logs or pg_repack.
"""

import argparse
import gzip
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import boto3
import psycopg

PRESERVED_EVENT_TYPES = (
    "ASSET_MATERIALIZATION",
    "ASSET_MATERIALIZATION_PLANNED",
    "ASSET_OBSERVATION",
    "ASSET_CHECK_EVALUATION",
    "ASSET_CHECK_EVALUATION_PLANNED",
)

EVENT_LOG_COLUMNS = (
    "id",
    "run_id",
    "event",
    "dagster_event_type",
    "timestamp",
    "step_key",
    "asset_key",
    "partition",
)


def _preserved_placeholders() -> str:
    return ", ".join(["%s"] * len(PRESERVED_EVENT_TYPES))


def build_candidate_count_sql() -> str:
    placeholders = _preserved_placeholders()
    return f"""
    SELECT COUNT(*)
    FROM event_logs
    WHERE timestamp < %s
      AND (dagster_event_type IS NULL OR dagster_event_type NOT IN ({placeholders}))
    """


def build_batch_select_sql() -> str:
    placeholders = _preserved_placeholders()
    return f"""
    SELECT id, run_id, event, dagster_event_type, timestamp, step_key, asset_key, partition
    FROM event_logs
    WHERE timestamp < %s
      AND (dagster_event_type IS NULL OR dagster_event_type NOT IN ({placeholders}))
    ORDER BY id
    LIMIT %s
    """


def build_batch_delete_sql() -> str:
    placeholders = _preserved_placeholders()
    return f"""
    WITH to_delete AS (
        SELECT id
        FROM event_logs
        WHERE timestamp < %s
          AND (dagster_event_type IS NULL OR dagster_event_type NOT IN ({placeholders}))
        ORDER BY id
        LIMIT %s
    )
    DELETE FROM event_logs
    WHERE id IN (SELECT id FROM to_delete)
    """


def build_delete_by_ids_sql() -> str:
    return """
    DELETE FROM event_logs
    WHERE id = ANY(%s)
    """


def serialize_rows_to_jsonl_gz(rows: list[tuple[Any, ...]]) -> bytes:
    """Serialize event_logs tuples to gzip-compressed UTF-8 JSON Lines."""
    lines: list[str] = []
    for row in rows:
        record = dict(zip(EVENT_LOG_COLUMNS, row, strict=True))
        ts = record.get("timestamp")
        if isinstance(ts, datetime):
            record["timestamp"] = ts.isoformat()
        lines.append(json.dumps(record, default=str))
    payload = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
    return gzip.compress(payload)


def archive_batch(
    rows: list[tuple[Any, ...]],
    batch_index: int,
    run_date: str,
    archive_dir: Path | None = None,
    s3_bucket: str | None = None,
    s3_prefix: str | None = None,
    s3_client: Any = None,
) -> list[str]:
    """Persist one batch as .jsonl.gz to local disk and/or S3 before deleting from Postgres."""
    if not rows:
        return []
    first_id = rows[0][0]
    last_id = rows[-1][0]
    filename = f"event_logs_batch_{batch_index:04d}_ids_{first_id}_{last_id}.jsonl.gz"
    compressed = serialize_rows_to_jsonl_gz(rows)
    written: list[str] = []

    if archive_dir is not None:
        dest = archive_dir / f"dt={run_date}" / filename
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(compressed)
        written.append(str(dest))

    if s3_prefix is not None:
        if not s3_bucket:
            raise ValueError("--archive-s3-prefix requires --archive-s3-bucket or env bucket")
        if s3_client is None:
            endpoint_url = (
                os.getenv("DAGSTER_COMPUTE_LOGS_ENDPOINT_URL") or os.getenv("S3_ENDPOINT_URL")
            )
            s3_client = boto3.client(
                "s3",
                endpoint_url=endpoint_url or None,
                region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
            )
        clean_prefix = s3_prefix.strip("/")
        key = f"{clean_prefix}/dt={run_date}/{filename}"
        s3_client.put_object(
            Bucket=s3_bucket,
            Key=key,
            Body=compressed,
            ContentType="application/x-ndjson",
            ContentEncoding="gzip",
        )
        written.append(f"s3://{s3_bucket}/{key}")

    return written


def inspect_and_purge(
    conninfo: str,
    older_than_days: int,
    batch_size: int,
    apply: bool,
    archive_dir: Path | None = None,
    s3_bucket: str | None = None,
    s3_prefix: str | None = None,
) -> dict[str, Any]:
    if apply and archive_dir is None and s3_prefix is None:
        raise ValueError(
            "Refusing to run --apply without an archive destination. "
            "Pass --archive-dir and/or --archive-s3-prefix so rows are archived before DELETE."
        )

    now_utc = datetime.now(UTC)
    cutoff = now_utc - timedelta(days=older_than_days)
    run_date = now_utc.strftime("%Y-%m-%d")

    with psycopg.connect(conninfo) as con:
        with con.cursor() as cur:
            cur.execute(
                "SELECT pg_size_pretty(pg_total_relation_size('event_logs')), COUNT(*) "
                "FROM event_logs"
            )
            size_pretty, total_rows = cur.fetchone()
            cur.execute(build_candidate_count_sql(), (cutoff, *PRESERVED_EVENT_TYPES))
            candidate_rows = int(cur.fetchone()[0])

            deleted_total = 0
            archived_objects: list[str] = []
            if apply and candidate_rows > 0:
                batch_index = 1
                while True:
                    cur.execute(
                        build_batch_select_sql(),
                        (cutoff, *PRESERVED_EVENT_TYPES, batch_size),
                    )
                    rows = cur.fetchall()
                    if not rows:
                        break
                    # Archive first: if writing to disk or S3 fails, DELETE never runs.
                    archived_objects.extend(
                        archive_batch(
                            rows=rows,
                            batch_index=batch_index,
                            run_date=run_date,
                            archive_dir=archive_dir,
                            s3_bucket=s3_bucket,
                            s3_prefix=s3_prefix,
                        )
                    )
                    ids = [int(r[0]) for r in rows]
                    cur.execute(build_delete_by_ids_sql(), (ids,))
                    deleted = cur.rowcount
                    con.commit()
                    deleted_total += deleted
                    batch_index += 1
                    if deleted < batch_size:
                        break

    return {
        "table_size": str(size_pretty),
        "total_rows": int(total_rows),
        "candidate_rows": candidate_rows,
        "deleted_rows": deleted_total,
        "archived_files": len(archived_objects),
        "archived_locations": archived_objects,
        "cutoff_utc": cutoff.isoformat(),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Archive and purge aged Dagster event_logs in safe batches."
    )
    parser.add_argument("--older-than-days", type=int, default=90)
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument(
        "--archive-dir",
        type=Path,
        default=None,
        help="Optional local directory for .jsonl.gz cold archives written before DELETE.",
    )
    parser.add_argument(
        "--archive-s3-bucket",
        type=str,
        default=os.getenv("DAGSTER_COMPUTE_LOGS_BUCKET", "dagster-logs"),
        help="Target S3 bucket when --archive-s3-prefix is set.",
    )
    parser.add_argument(
        "--archive-s3-prefix",
        type=str,
        default=None,
        help="Optional S3 key prefix (e.g. event-logs-archive) for .jsonl.gz archives.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Actually archive and delete rows (omit for dry-run inspection).",
    )
    args = parser.parse_args(argv)

    conninfo = (
        f"host={os.getenv('DAGSTER_PG_HOST', 'localhost')} "
        f"port={os.getenv('DAGSTER_PG_PORT', '5439')} "
        f"dbname={os.getenv('DAGSTER_PG_DB', 'dagster_control')} "
        f"user={os.getenv('DAGSTER_PG_USER', 'grid')} "
        f"password={os.getenv('DAGSTER_PG_PASSWORD', 'grid')}"
    )
    stats = inspect_and_purge(
        conninfo=conninfo,
        older_than_days=args.older_than_days,
        batch_size=args.batch_size,
        apply=args.apply,
        archive_dir=args.archive_dir,
        s3_bucket=args.archive_s3_bucket,
        s3_prefix=args.archive_s3_prefix,
    )
    mode = "APPLY" if args.apply else "DRY-RUN"
    print(
        f"[{mode}] event_logs size={stats['table_size']}, total={stats['total_rows']}, "
        f"eligible_before={stats['cutoff_utc']}: {stats['candidate_rows']}, "
        f"archived_files={stats['archived_files']}, deleted={stats['deleted_rows']}"
    )
    if args.apply and int(stats["deleted_rows"]) > 0:
        print("Next step: run 'VACUUM (ANALYZE) event_logs;' or pg_repack to reclaim disk space.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
