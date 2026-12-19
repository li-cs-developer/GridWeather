{{
    config(
        materialized='table',
        schema='ANALYTICS'
    )
}}

select
    coalesce(w.record_date, l.log_date) as date_key,
    w.temp_max_c,
    w.temp_min_c,
    w.precipitation_mm,
    w.snowfall_cm,
    w.wind_max_kmh,
    w.heating_degree_days,
    w.has_snowfall,
    l.kwh_used,
    l.gas_m3,
    l.commute_minutes,
    l.transport_mode,
    l.is_extreme_commute,
    case
        when w.heating_degree_days > 0
            then l.kwh_used / w.heating_degree_days
        else null
    end as kwh_per_heating_degree_day,
    case
        when w.has_snowfall = true then 'Snow'
        else 'Clear'
    end as weather_category
from {{ ref('stg_weather') }} w
full outer join {{ ref('stg_logs') }} l
    on w.record_date = l.log_date