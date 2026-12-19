-- Transaction fact. Each valid transaction is converted to the base currency
-- (EUR) using the FX rate that applied on its own transaction date, so a late
-- rate change never silently restates a past day.
--
-- amount_eur = amount / rate_per_eur, because rate_per_eur is the number of
-- units of the transaction currency that equal 1 EUR on that day.

with txn as (
    select * from {{ ref('stg_transactions') }}
),

fx as (
    select * from {{ ref('stg_fx_rates') }}
)

select
    txn.transaction_id,
    txn.account_id,
    txn.txn_date,
    txn.currency,
    txn.txn_type,
    txn.merchant,
    txn.amount as amount_original,
    fx.rate_per_eur,
    cast(txn.amount / fx.rate_per_eur as decimal(18, 2)) as amount_eur
from txn
inner join fx
    on fx.currency = txn.currency
    and fx.rate_date = txn.txn_date
