select
    bidding_zone,
    delivery_date,
    timestamp_utc,
    price_eur_mwh,
    resolution_minutes,
    ingested_at_utc
from {{ source('raw', 'energy_charts_spot_prices') }}
