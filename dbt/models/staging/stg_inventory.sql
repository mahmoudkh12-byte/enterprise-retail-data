select
    product_id,
    branch_id,
    stock_date,
    stock_qty,
    reorder_point
from {{ source('erp', 'inventory') }}
