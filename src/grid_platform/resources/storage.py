import json
from abc import ABC, abstractmethod
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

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
        """Persist verbatim response text under a timestamped key and return its URI/path."""

    @abstractmethod
    def read_latest_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "json",
    ) -> tuple[str, datetime, str]:
        """Return (object_name, fetched_at_utc, raw_body) for the newest landing snapshot."""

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

    def _landing_dir(self, source: str, dataset: str, scope_key: str, delivery_date: date) -> Path:
        return (
            self._root()
            / "landing"
            / source
            / dataset
            / scope_key
            / f"date={delivery_date.isoformat()}"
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

    def read_latest_landing_text(
        self,
        source: str,
        dataset: str,
        scope_key: str,
        delivery_date: date,
        extension: str = "json",
    ) -> tuple[str, datetime, str]:
        directory = self._landing_dir(source, dataset, scope_key, delivery_date)
        files = sorted(directory.glob(f"*.{extension}"))
        if not files:
            raise FileNotFoundError(
                f"No landing .{extension} files in {directory} for {scope_key} "
                f"on {delivery_date.isoformat()}"
            )
        latest = files[-1]
        fetched_at_utc = datetime.strptime(latest.stem, LANDING_TIMESTAMP_FMT).replace(tzinfo=UTC)
        return latest.name, fetched_at_utc, latest.read_text(encoding="utf-8")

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
