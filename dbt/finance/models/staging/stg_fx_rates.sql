-- One FX rate per (rate_date, currency). If a batch is reloaded the newest row
-- wins, so staging is stable even after an idempotent re-run.

with ranked as (

    select
        *,
        row_number() over (
            partition by rate_date, currency
            order by ingested_at desc
        ) as rn
    from {{ source('raw', 'raw_fx_rates') }}

)

select
    rate_date,
    currency,
    cast(rate_per_eur as double) as rate_per_eur,
    source
from ranked
where rn = 1
