{{
    config(
        materialized='table',
        schema='STAGING'
    )
}}

select
    record_date,
    cast(temp_max_c as decimal(6,2)) as temp_max_c,
    cast(temp_min_c as decimal(6,2)) as temp_min_c,
    cast(precipitation_mm as decimal(8,2)) as precipitation_mm,
    cast(snowfall_cm as decimal(8,2)) as snowfall_cm,
    cast(wind_max_kmh as decimal(8,2)) as wind_max_kmh,
    greatest(
        0,
        18 - ((coalesce(temp_max_c, 0) + coalesce(temp_min_c, 0)) / 2.0)
    ) as heating_degree_days,
    case
        when snowfall_cm > 0 then true
        else false
    end as has_snowfall,
    ingested_at
from (
    select
        record_date,
        temp_max_c,
        temp_min_c,
        precipitation_mm,
        snowfall_cm,
        wind_max_kmh,
        ingested_at,
        row_number() over (
            partition by record_date
            order by ingested_at desc
        ) as rn
    from RAW.WEATHER_DAILY
) x
where rn = 1