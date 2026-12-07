-- One row per sale_date, store and sales channel, with city weather attached.
with daily as (
    select
        sale_date,
        store_id,
        sales_channel,
        count(distinct source_order_id)   as order_count,
        count(*)                          as line_count,
        sum(quantity)                     as units_sold,
        sum(discount_amount)              as total_discount,
        sum(line_total)                   as total_sales,
        sum(total_cost)                   as total_cost,
        sum(profit)                       as total_profit
    from {{ ref('fct_sales') }}
    group by sale_date, store_id, sales_channel
)

select
    d.sale_date,
    d.store_id,
    d.sales_channel,
    d.order_count,
    d.line_count,
    d.units_sold,
    d.total_discount,
    d.total_sales,
    d.total_cost,
    d.total_profit,
    w.temperature_mean,
    w.temperature_max,
    w.temperature_min,
    w.rainfall,
    w.weather_code
from daily d
left join {{ ref('int_weather_by_store') }} w
    on d.sale_date = w.observation_date
   and d.store_id = w.store_id
