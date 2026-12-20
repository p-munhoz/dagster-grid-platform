select
    mba,
    delivery_date,
    timestamp_utc,
    imbl_sales_price,
    imbl_purchase_price,
    imbl_spot_difference_price,
    ingested_at_utc
from {{ source('raw', 'esett_imbalance_prices') }}
