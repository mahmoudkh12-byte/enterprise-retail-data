-- Unified sales fact: completed POS lines and delivered online items.
-- Use this for total-sales KPIs. Do not add it to any order-line-only measure.
select
    sales_line_id,
    source_line_id,
    sales_channel,
    source_order_id,
    sale_datetime_utc,
    sale_date,
    store_id,
    customer_id,
    product_id,
    payment_method,
    quantity,
    unit_price,
    discount_amount,
    line_total,
    total_cost,
    profit
from {{ ref('int_sales_lines') }}
