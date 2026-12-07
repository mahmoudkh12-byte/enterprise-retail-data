select
    product_id,
    store_id,
    op,
    seq,
    ts,
    quantity_on_hand
from {{ source('erp_cdc', 'inventory_cdc_change_record') }}
