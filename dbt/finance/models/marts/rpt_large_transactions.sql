{{ config(materialized='view') }}

-- Q3b: anomaly shortlist — the largest transactions by EUR value, the kind of row
-- an analyst would review. Threshold is deliberately simple for the demo.

select
    transaction_id,
    account_id,
    txn_date,
    currency,
    amount_original,
    amount_eur
from {{ ref('fct_transactions') }}
where amount_eur > 4900
order by amount_eur desc
