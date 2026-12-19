{{
    config(
        materialized='table',
        schema='STAGING'
    )
}}

select
    log_date,
    cast(kwh_used as decimal(10,2)) as kwh_used,
    cast(gas_m3 as decimal(10,2)) as gas_m3,
    cast(commute_minutes as integer) as commute_minutes,
    coalesce(transport_mode, 'Unknown') as transport_mode,
    notes,
    avg(commute_minutes) over () as avg_commute_minutes,
    case
        when commute_minutes > avg(commute_minutes) over () * 1.20 then true
        else false
    end as is_extreme_commute,
    ingested_at
from (
    select
        log_date,
        kwh_used,
        gas_m3,
        commute_minutes,
        transport_mode,
        notes,
        ingested_at,
        row_number() over (
            partition by log_date
            order by ingested_at desc
        ) as rn
    from RAW.ENERGY_COMMUTE
) x
where rn = 1