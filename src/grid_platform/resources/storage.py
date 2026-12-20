import json
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, BinaryIO

import boto3
import dagster as dg
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

LANDING_TIMESTAMP_FMT = "%Y%m%dT%H%M%S%fZ"


class BaseStorageResource(dg.ConfigurableResource, ABC):
    """Storage-agnostic contract for local disk (Parts 1-4) and S3 storage (Parts 5-9)."""

    @abstractmethod
    def write_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        raw_body: str,
        fetched_at_utc: datetime,
        extension: str = "json",
    ) -> str:
        """Persist verbatim response text for a single day and return its URI/path."""

    @abstractmethod
    def write_landing_chunk_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        start_date: date,
        end_date: date,
        raw_body: str,
        fetched_at_utc: datetime,
        extension: str = "json",
    ) -> str:
        """Persist a multi-day backfill payload covering [start_date, end_date]."""

    @abstractmethod
    def read_latest_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "json",
    ) -> tuple[str, datetime, str]:
        """Return (object_name, fetched_at_utc, raw_body) for the newest snapshot covering date."""

    @abstractmethod
    @contextmanager
    def open_latest_landing_stream(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "xml",
    ) -> Iterator[tuple[str, datetime, BinaryIO]]:
        """Yield (object_name, fetched_at_utc, binary_stream) for incremental parsing."""

    @abstractmethod
    def write_http_audit_jsonl(
        self,
        run_id: str,
        audit_id: str,
        entries: list[dict[str, Any]],
    ) -> str:
        """Persist scrubbed HTTP audit entries as JSON Lines and return the URI/path."""


def _parse_stamp_from_filename(filename: str) -> datetime:
    stem = Path(filename).stem
    return datetime.strptime(stem, LANDING_TIMESTAMP_FMT).replace(tzinfo=UTC)


class LocalStorageResource(BaseStorageResource):
    """Local filesystem implementation of BaseStorageResource."""

    base_dir: str = "data"

    def _root(self) -> Path:
        return Path(self.base_dir).resolve()

    def _scope_landing_root(self, source: str, dataset: str, scope_key: str) -> Path:
        return self._root() / "landing" / source / dataset / scope_key

    def _landing_dir(self, source: str, dataset: str, scope_key: str, delivery_date: date) -> Path:
        return (
            self._scope_landing_root(source, dataset, scope_key)
            / f"date={delivery_date.isoformat()}"
        )

    def _landing_chunk_dir(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        start_date: date,
        end_date: date,
    ) -> Path:
        return (
            self._scope_landing_root(source, dataset, scope_key)
            / "chunks"
            / f"{start_date.isoformat()}_{end_date.isoformat()}"
        )

    def write_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        raw_body: str,
        fetched_at_utc: datetime,
        extension: str = "json",
    ) -> str:
        stamp = fetched_at_utc.astimezone(UTC).strftime(LANDING_TIMESTAMP_FMT)
        out_dir = self._landing_dir(source, dataset, scope_key, delivery_date)
        output_path = out_dir / f"{stamp}.{extension}"
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(raw_body, encoding="utf-8")
        return str(output_path)

    def write_landing_chunk_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        start_date: date,
        end_date: date,
        raw_body: str,
        fetched_at_utc: datetime,
        extension: str = "json",
    ) -> str:
        stamp = fetched_at_utc.astimezone(UTC).strftime(LANDING_TIMESTAMP_FMT)
        out_dir = self._landing_chunk_dir(source, dataset, scope_key, start_date, end_date)
        output_path = out_dir / f"{stamp}.{extension}"
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(raw_body, encoding="utf-8")
        return str(output_path)

    def _find_latest_landing_file(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "json",
    ) -> tuple[Path, datetime]:
        candidates: list[tuple[datetime, Path]] = []

        day_dir = self._landing_dir(source, dataset, scope_key, delivery_date)
        if day_dir.exists():
            for file_path in day_dir.glob(f"*.{extension}"):
                candidates.append((_parse_stamp_from_filename(file_path.name), file_path))

        chunks_root = self._scope_landing_root(source, dataset, scope_key) / "chunks"
        if chunks_root.exists():
            for chunk_dir in chunks_root.iterdir():
                if not chunk_dir.is_dir() or "_" not in chunk_dir.name:
                    continue
                start_str, end_str = chunk_dir.name.split("_", maxsplit=1)
                try:
                    chunk_start = date.fromisoformat(start_str)
                    chunk_end = date.fromisoformat(end_str)
                except ValueError:
                    continue
                if chunk_start <= delivery_date <= chunk_end:
                    for file_path in chunk_dir.glob(f"*.{extension}"):
                        candidates.append((_parse_stamp_from_filename(file_path.name), file_path))

        if not candidates:
            raise FileNotFoundError(
                f"No landing .{extension} files for {source}/{dataset}/{scope_key} "
                f"covering {delivery_date.isoformat()}"
            )

        candidates.sort(key=lambda item: (item[0], str(item[1])))
        fetched_at_utc, latest = candidates[-1]
        return latest, fetched_at_utc

    def read_latest_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "json",
    ) -> tuple[str, datetime, str]:
        latest, fetched_at_utc = self._find_latest_landing_file(
            source, dataset, scope_key, delivery_date, extension=extension
        )
        scope_root = self._scope_landing_root(source, dataset, scope_key)
        rel_name = str(latest.relative_to(scope_root))
        return rel_name, fetched_at_utc, latest.read_text(encoding="utf-8")

    @contextmanager
    def open_latest_landing_stream(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "xml",
    ) -> Iterator[tuple[str, datetime, BinaryIO]]:
        latest, fetched_at_utc = self._find_latest_landing_file(
            source, dataset, scope_key, delivery_date, extension=extension
        )
        scope_root = self._scope_landing_root(source, dataset, scope_key)
        rel_name = str(latest.relative_to(scope_root))
        with latest.open("rb") as handle:
            yield rel_name, fetched_at_utc, handle

    def write_http_audit_jsonl(
        self,
        run_id: str,
        audit_id: str,
        entries: list[dict[str, Any]],
    ) -> str:
        output_path = self._root() / "http_audit" / f"run_id={run_id}" / f"{audit_id}.jsonl"
        output_path.parent.mkdir(parents=True, exist_ok=True)
        payload = "\n".join(json.dumps(entry, separators=(",", ":")) for entry in entries) + "\n"
        output_path.write_text(payload, encoding="utf-8")
        return str(output_path)


class S3StorageResource(BaseStorageResource):
    """S3-compatible object storage backend (tested against SeaweedFS S3 on port 8333).

    Because boto3 communicates directly with S3 without passing through HttpAuditResource,
    uploading HTTP audit logs to S3 cannot trigger a recursive logging loop.
    """

    endpoint_url: str = "http://localhost:8333"
    bucket: str = "grid-landing"
    access_key_id: str = "grid-access-key"
    secret_access_key: str = "grid-secret-key"
    region_name: str = "us-east-1"

    def create_s3_client(self) -> Any:
        return boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_access_key,
            region_name=self.region_name,
            config=BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
            ),
        )

    def _ensure_bucket(self, client: Any) -> None:
        try:
            client.head_bucket(Bucket=self.bucket)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in ("404", "NoSuchBucket", "NotFound"):
                client.create_bucket(Bucket=self.bucket)
            else:
                raise

    def _scope_prefix(self, source: str, dataset: str, scope_key: str) -> str:
        return f"landing/{source}/{dataset}/{scope_key}"

    def _list_keys(self, client: Any, prefix: str) -> list[str]:
        keys: list[str] = []
        continuation_token: str | None = None
        while True:
            kwargs: dict[str, Any] = {"Bucket": self.bucket, "Prefix": prefix}
            if continuation_token:
                kwargs["ContinuationToken"] = continuation_token
            response = client.list_objects_v2(**kwargs)
            for item in response.get("Contents", []):
                keys.append(item["Key"])
            if not response.get("IsTruncated"):
                break
            continuation_token = response.get("NextContinuationToken")
        return keys

    def write_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        raw_body: str,
        fetched_at_utc: datetime,
        extension: str = "json",
    ) -> str:
        client = self.create_s3_client()
        self._ensure_bucket(client)
        stamp = fetched_at_utc.astimezone(UTC).strftime(LANDING_TIMESTAMP_FMT)
        key = (
            f"{self._scope_prefix(source, dataset, scope_key)}/"
            f"date={delivery_date.isoformat()}/{stamp}.{extension}"
        )
        client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=raw_body.encode("utf-8"),
        )
        return f"s3://{self.bucket}/{key}"

    def write_landing_chunk_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        start_date: date,
        end_date: date,
        raw_body: str,
        fetched_at_utc: datetime,
        extension: str = "json",
    ) -> str:
        client = self.create_s3_client()
        self._ensure_bucket(client)
        stamp = fetched_at_utc.astimezone(UTC).strftime(LANDING_TIMESTAMP_FMT)
        key = (
            f"{self._scope_prefix(source, dataset, scope_key)}/"
            f"chunks/{start_date.isoformat()}_{end_date.isoformat()}/{stamp}.{extension}"
        )
        client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=raw_body.encode("utf-8"),
        )
        return f"s3://{self.bucket}/{key}"

    def _find_latest_s3_key(
        self,
        client: Any,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "json",
    ) -> tuple[str, datetime]:
        scope_prefix = self._scope_prefix(source, dataset, scope_key)
        candidates: list[tuple[datetime, str]] = []
        suffix = f".{extension}"

        day_prefix = f"{scope_prefix}/date={delivery_date.isoformat()}/"
        for key in self._list_keys(client, day_prefix):
            if key.endswith(suffix):
                candidates.append((_parse_stamp_from_filename(key.rsplit("/", 1)[-1]), key))

        chunks_prefix = f"{scope_prefix}/chunks/"
        for key in self._list_keys(client, chunks_prefix):
            if not key.endswith(suffix):
                continue
            rel = key[len(chunks_prefix) :]
            if "/" not in rel:
                continue
            chunk_folder, filename = rel.split("/", 1)
            if "_" not in chunk_folder:
                continue
            start_str, end_str = chunk_folder.split("_", 1)
            try:
                chunk_start = date.fromisoformat(start_str)
                chunk_end = date.fromisoformat(end_str)
            except ValueError:
                continue
            if chunk_start <= delivery_date <= chunk_end:
                candidates.append((_parse_stamp_from_filename(filename), key))

        if not candidates:
            raise FileNotFoundError(
                f"No S3 landing .{extension} objects under s3://{self.bucket}/{scope_prefix} "
                f"covering {delivery_date.isoformat()}"
            )

        candidates.sort(key=lambda item: (item[0], item[1]))
        fetched_at_utc, latest_key = candidates[-1]
        return latest_key, fetched_at_utc

    def read_latest_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "json",
    ) -> tuple[str, datetime, str]:
        client = self.create_s3_client()
        latest_key, fetched_at_utc = self._find_latest_s3_key(
            client, source, dataset, scope_key, delivery_date, extension=extension
        )
        response = client.get_object(Bucket=self.bucket, Key=latest_key)
        body = response["Body"].read().decode("utf-8")
        scope_prefix = f"{self._scope_prefix(source, dataset, scope_key)}/"
        rel_name = latest_key[len(scope_prefix) :]
        return rel_name, fetched_at_utc, body

    @contextmanager
    def open_latest_landing_stream(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "xml",
    ) -> Iterator[tuple[str, datetime, BinaryIO]]:
        client = self.create_s3_client()
        latest_key, fetched_at_utc = self._find_latest_s3_key(
            client, source, dataset, scope_key, delivery_date, extension=extension
        )
        response = client.get_object(Bucket=self.bucket, Key=latest_key)
        body_stream = response["Body"]
        scope_prefix = f"{self._scope_prefix(source, dataset, scope_key)}/"
        rel_name = latest_key[len(scope_prefix) :]
        try:
            yield rel_name, fetched_at_utc, body_stream
        finally:
            body_stream.close()

    def write_http_audit_jsonl(
        self,
        run_id: str,
        audit_id: str,
        entries: list[dict[str, Any]],
    ) -> str:
        client = self.create_s3_client()
        self._ensure_bucket(client)
        key = f"http_audit/run_id={run_id}/{audit_id}.jsonl"
        payload = "\n".join(json.dumps(entry, separators=(",", ":")) for entry in entries) + "\n"
        client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=payload.encode("utf-8"),
            ContentType="application/x-ndjson",
        )
        return f"s3://{self.bucket}/{key}"
