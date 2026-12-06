select
    order_id,
    customer_id,
    order_date,
    order_status,
    total_amount
from {{ source('ecommerce', 'online_orders') }}
where order_status = 'completed'
