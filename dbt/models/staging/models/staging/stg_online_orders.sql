select
    order_id,
    order_date,
    customer_id,
    sku,
    quantity,
    amount,
    channel
from {{ source('online', 'online_orders') }}
