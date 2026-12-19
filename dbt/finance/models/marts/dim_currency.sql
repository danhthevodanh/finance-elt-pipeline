-- Currency dimension, derived from the FX feed.

select
    currency as currency_code,
    (currency = 'EUR') as is_base_currency
from (
    select distinct currency
    from {{ ref('stg_fx_rates') }}
)
