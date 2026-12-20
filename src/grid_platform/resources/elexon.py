import dagster as dg

from grid_platform.resources.http_audit import (
    HttpAuditResource,
    raise_for_status_scrubbed,
)


class ElexonClientResource(dg.ConfigurableResource):
    """Client for the public Elexon BMRS Insights API (GB electricity generation XML)."""

    http_audit: dg.ResourceDependency[HttpAuditResource]
    base_url: str = "https://data.elexon.co.uk/bmrs/api/v1"

    def fetch_fuelhh_xml_raw(
        self,
        settlement_date: str,
        run_id: str,
        job_name: str,
    ) -> str:
        """Fetch GB half-hourly generation by fuel type (FUELHH) as verbatim XML."""
        with self.http_audit.client(run_id=run_id, job_name=job_name) as client:
            response = client.get(
                f"{self.base_url}/datasets/FUELHH",
                params={
                    "settlementDateFrom": settlement_date,
                    "settlementDateTo": settlement_date,
                    "format": "xml",
                },
                headers={"Accept": "application/xml"},
            )
            raise_for_status_scrubbed(response)
            return response.text
