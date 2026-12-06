select
    sku,
    store_id,
    stock_on_hand,
    reorder_point,
    snapshot_date
from {{ source('erp', 'erp_inventory') }}
