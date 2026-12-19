{{ config(materialized='view') }}

-- Q1: total transaction value by currency and in EUR, per day.

select
    txn_date,
    currency,
    count(*) as txn_count,
    sum(amount_original) as total_original,
    sum(amount_eur) as total_eur
from {{ ref('fct_transactions') }}
group by txn_date, currency
order by txn_date, currency
