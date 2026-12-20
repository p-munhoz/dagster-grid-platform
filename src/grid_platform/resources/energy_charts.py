import dagster as dg

from grid_platform.resources.http_audit import (
    HttpAuditResource,
    raise_for_status_scrubbed,
)


class EnergyChartsClientResource(dg.ConfigurableResource):
    """Client for the public Energy-Charts API (Fraunhofer ISE)."""

    http_audit: dg.ResourceDependency[HttpAuditResource]
    base_url: str = "https://api.energy-charts.info"

    def fetch_spot_prices_raw(
        self,
        bidding_zone: str,
        delivery_date: str,
        run_id: str,
        job_name: str,
    ) -> str:
        with self.http_audit.client(run_id=run_id, job_name=job_name) as client:
            response = client.get(
                f"{self.base_url}/price",
                params={"bzn": bidding_zone, "start": delivery_date, "end": delivery_date},
            )
            raise_for_status_scrubbed(response)
            return response.text
