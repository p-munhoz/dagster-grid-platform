from datetime import UTC, datetime

import dagster as dg
import httpx

from grid_platform.resources.http_audit import (
    HttpAuditResource,
    raise_for_status_scrubbed,
)


def _parse_mba_options(countries: list[dict]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for country in countries:
        for mba in country.get("mbas", []):
            mapping[mba["name"]] = mba["code"]
    return mapping


class ESettClientResource(dg.ConfigurableResource):
    """Client for the public eSett Open Data API (Nordic imbalance settlement)."""

    http_audit: dg.ResourceDependency[HttpAuditResource]
    base_url: str = "https://api.opendata.esett.com"

    def fetch_mba_options(
        self,
        run_id: str,
        job_name: str,
        endpoint: str = "EXP14",
        client: httpx.Client | None = None,
    ) -> dict[str, str]:
        if client is not None:
            response = client.get(f"{self.base_url}/{endpoint}/MBAOptions")
            raise_for_status_scrubbed(response)
            return _parse_mba_options(response.json())

        with self.http_audit.client(run_id=run_id, job_name=job_name) as managed:
            response = managed.get(f"{self.base_url}/{endpoint}/MBAOptions")
            raise_for_status_scrubbed(response)
            return _parse_mba_options(response.json())

    def _fetch_mba_dataset_raw(
        self,
        endpoint_prefix: str,
        dataset_path: str,
        mba_name: str,
        start_utc: datetime,
        end_utc: datetime,
        run_id: str,
        job_name: str,
    ) -> tuple[str, str]:
        start_str = start_utc.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        end_str = end_utc.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")

        with self.http_audit.client(run_id=run_id, job_name=job_name) as client:
            mba_codes = self.fetch_mba_options(
                run_id=run_id, job_name=job_name, endpoint=endpoint_prefix, client=client
            )
            if mba_name not in mba_codes:
                known = ", ".join(sorted(mba_codes))
                raise ValueError(f"Unknown eSett MBA '{mba_name}'. Available MBAs: {known}")

            eic_code = mba_codes[mba_name]
            response = client.get(
                f"{self.base_url}/{endpoint_prefix}/{dataset_path}",
                params={"start": start_str, "end": end_str, "mba": eic_code},
            )
            raise_for_status_scrubbed(response)
            return eic_code, response.text

    def fetch_imbalance_prices_raw(
        self,
        mba_name: str,
        start_utc: datetime,
        end_utc: datetime,
        run_id: str,
        job_name: str,
    ) -> tuple[str, str]:
        return self._fetch_mba_dataset_raw(
            endpoint_prefix="EXP14",
            dataset_path="Prices",
            mba_name=mba_name,
            start_utc=start_utc,
            end_utc=end_utc,
            run_id=run_id,
            job_name=job_name,
        )

    def fetch_production_volumes_raw(
        self,
        mba_name: str,
        start_utc: datetime,
        end_utc: datetime,
        run_id: str,
        job_name: str,
    ) -> tuple[str, str]:
        return self._fetch_mba_dataset_raw(
            endpoint_prefix="EXP16",
            dataset_path="Volumes",
            mba_name=mba_name,
            start_utc=start_utc,
            end_utc=end_utc,
            run_id=run_id,
            job_name=job_name,
        )
