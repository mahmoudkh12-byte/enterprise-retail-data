-- Current inventory state per product-store key, replayed from CDC.
-- Highest seq wins (ts is not the ordering key). Tombstones are kept (is_deleted = true).
-- Duplicate (product_id, store_id, seq) rows carry the same payload, so row_number is safe.

with ranked as (
    select
        product_id,
        store_id,
        op,
        seq,
        ts,
        quantity_on_hand,
        row_number() over (
            partition by product_id, store_id
            order by seq desc
        ) as rn
    from {{ ref('stg_inventory_cdc') }}
)

select
    product_id,
    store_id,
    case when op = 'D' then cast(null as decimal(18,3)) else quantity_on_hand end as quantity_on_hand,
    (op = 'D')   as is_deleted,
    seq          as last_seq,
    ts           as last_event_ts
from ranked
where rn = 1
