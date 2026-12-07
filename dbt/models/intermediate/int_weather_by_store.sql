-- City-level weather attached to every store in that city (weather is not branch-level).
select
    w.observation_date,
    s.store_id,
    w.city,
    w.temperature_mean,
    w.temperature_max,
    w.temperature_min,
    w.rainfall,
    w.weather_code
from {{ ref('stg_weather_observations') }} w
inner join {{ ref('stg_stores') }} s
    on w.city = s.city
