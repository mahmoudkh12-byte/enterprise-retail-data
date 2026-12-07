-- Consumer-facing current inventory: active product-store pairs only.
select
    product_id,
    store_id,
    quantity_on_hand,
    last_seq,
    last_event_ts
from {{ ref('int_inventory_current') }}
where is_deleted = false
