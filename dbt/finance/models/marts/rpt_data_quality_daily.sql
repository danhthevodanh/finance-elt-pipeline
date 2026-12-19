{{ config(materialized='view') }}

-- Q3a: daily data-quality: how many rows were valid, rejected or duplicated, and
-- the overall error rate for the day.

with per_status as (
    select
        txn_date,
        record_status,
        count(*) as n
    from {{ ref('stg_transactions_classified') }}
    group by txn_date, record_status
)

select
    txn_date,
    sum(case when record_status = 'valid' then n else 0 end) as valid_count,
    sum(case when record_status = 'rejected' then n else 0 end) as rejected_count,
    sum(case when record_status = 'duplicate' then n else 0 end) as duplicate_count,
    sum(n) as total_count,
    round(
        100.0 * sum(case when record_status <> 'valid' then n else 0 end) / nullif(sum(n), 0),
        3
    ) as error_rate_pct
from per_status
group by txn_date
order by txn_date
