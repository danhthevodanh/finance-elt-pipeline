-- Quality gate (ERROR): the fact table inner-joins FX rates, so a valid
-- transaction whose (date, currency) has no rate would silently disappear.
-- Name the missing pairs here instead of only failing the row-count recon.
{{ config(severity='error', tags=['quality_gate']) }}

select distinct t.txn_date, t.currency
from {{ ref('stg_transactions') }} as t
left join {{ ref('stg_fx_rates') }} as fx
    on fx.currency = t.currency
   and fx.rate_date = t.txn_date
where fx.rate_per_eur is null
