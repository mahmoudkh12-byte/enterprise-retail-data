-- Weekly inventory snapshot with the contract Gold fields.
-- quantity_on_hand is semi-additive: never sum it across snapshot_date.
select
    snapshot_date,
    product_id,
    store_id,
    quantity_on_hand,
    quantity_reserved,
    reorder_level,
    unit_cost,
    quantity_on_hand - quantity_reserved                         as quantity_available,
    (quantity_on_hand - quantity_reserved) <= reorder_level      as is_below_reorder_level,
    cast(quantity_on_hand * unit_cost as decimal(18,2))          as inventory_value
from {{ ref('stg_inventory_snapshot') }}
