select
    date as sale_date,
    store_id,
    sku,
    units_sold,
    revenue,
    transactions
from {{ source('pos', 'pos_daily') }}
