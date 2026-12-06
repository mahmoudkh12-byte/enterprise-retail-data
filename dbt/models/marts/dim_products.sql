select
    product_id,
    product_name,
    category,
    brand,
    unit_price,
    cost,
    stock_quantity,
    warehouse_id,
    stock_status,
    unit_price - cost as margin_per_unit
from {{ ref('int_product_inventory') }}
