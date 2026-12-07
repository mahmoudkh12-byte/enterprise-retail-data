-- Unified sold lines: completed POS lines plus delivered online items.
-- Grain: one row per sold product line. Sale date uses Africa/Cairo (named zone, no fixed offset).
-- total_cost is a load-time snapshot: quantity * products.unit_cost.

with pos_lines as (
    select
        concat('pos-', l.transaction_line_id)            as sales_line_id,
        l.transaction_line_id                            as source_line_id,
        'POS'                                            as sales_channel,
        l.transaction_id                                 as source_order_id,
        t.transaction_datetime                           as sale_datetime_utc,
        t.store_id                                       as store_id,
        coalesce(t.customer_id, '{{ var("unknown_customer_id") }}') as customer_id,
        l.product_id,
        t.payment_method,
        l.quantity,
        l.unit_price,
        l.discount_amount,
        l.line_total
    from {{ ref('stg_pos_transaction_lines') }} l
    inner join {{ ref('stg_pos_transactions') }} t
        on l.transaction_id = t.transaction_id
    where t.transaction_status = 'completed'
),

online_lines as (
    select
        concat('online-', i.order_item_id)               as sales_line_id,
        i.order_item_id                                  as source_line_id,
        o.sales_channel                                  as sales_channel,
        i.order_id                                       as source_order_id,
        o.order_datetime                                 as sale_datetime_utc,
        '{{ var("online_store_id") }}'                   as store_id,
        o.customer_id                                    as customer_id,
        i.product_id,
        o.payment_method,
        i.quantity,
        i.unit_price,
        i.discount_amount,
        i.line_total
    from {{ ref('stg_online_order_items') }} i
    inner join {{ ref('stg_online_orders') }} o
        on i.order_id = o.order_id
    where o.order_status = 'delivered'
),

unioned as (
    select * from pos_lines
    union all
    select * from online_lines
)

select
    u.sales_line_id,
    u.source_line_id,
    u.sales_channel,
    u.source_order_id,
    u.sale_datetime_utc,
{% if target.type == 'duckdb' %}
    cast(timezone('{{ var("reporting_timezone") }}', u.sale_datetime_utc) as date) as sale_date,
{% else %}
    cast(from_utc_timestamp(u.sale_datetime_utc, '{{ var("reporting_timezone") }}') as date) as sale_date,
{% endif %}
    u.store_id,
    u.customer_id,
    u.product_id,
    u.payment_method,
    u.quantity,
    u.unit_price,
    u.discount_amount,
    u.line_total,
    cast(u.quantity * p.unit_cost as decimal(18,2))                      as total_cost,
    cast(u.line_total - (u.quantity * p.unit_cost) as decimal(18,2))     as profit
from unioned u
left join {{ ref('stg_products') }} p
    on u.product_id = p.product_id
