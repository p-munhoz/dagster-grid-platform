import json
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, BinaryIO

import dagster as dg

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

    def _parse_stamp(self, path: Path) -> datetime:
        return datetime.strptime(path.stem, LANDING_TIMESTAMP_FMT).replace(tzinfo=UTC)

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
                candidates.append((self._parse_stamp(file_path), file_path))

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
                        candidates.append((self._parse_stamp(file_path), file_path))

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
