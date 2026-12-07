{{ config(materialized='view') }}

with source as (

    select * from {{ source('api', 'weather_observations') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by observation_date, city
            order by retrieved_at desc
        ) as row_number_latest
    from source

)

select
    cast(observation_date as date)              as observation_date,
    cast(city as string)                        as city,
    cast(latitude as decimal(9,6))              as latitude,
    cast(longitude as decimal(9,6))             as longitude,
    cast(temperature_mean as decimal(5,2))      as temperature_mean,
    cast(temperature_max as decimal(5,2))       as temperature_max,
    cast(temperature_min as decimal(5,2))       as temperature_min,
    cast(rainfall as decimal(8,2))              as rainfall,
    cast(weather_code as int)                   as weather_code,
    cast(source_name as string)                 as source_name,
    cast(retrieved_at as timestamp)             as retrieved_at
from deduplicated
where row_number_latest = 1
