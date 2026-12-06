with pos as (
    select
        transaction_id as sale_id,
        branch_id,
        business_date as sale_date,
        'pos' as channel,
        null as customer_id,
        total_amount as amount
    from {{ ref('stg_pos_transactions') }}
),

ecom as (
    select
        order_id as sale_id,
        null as branch_id,
        order_date as sale_date,
        'online' as channel,
        customer_id,
        total_amount as amount
    from {{ ref('stg_ecommerce_orders') }}
)

select * from pos
union all
select * from ecom
