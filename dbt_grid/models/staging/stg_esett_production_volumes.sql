select
    mba,
    delivery_date,
    timestamp_utc,
    hydro,
    nuclear,
    wind,
    total,
    ingested_at_utc
from {{ source('raw', 'esett_production_volumes') }}
