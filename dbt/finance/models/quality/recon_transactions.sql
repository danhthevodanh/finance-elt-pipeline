-- Row-count reconciliation of the raw -> staging split.
-- The invariant is:  raw_count = valid + rejected + duplicate, so `difference`
-- must always be 0. The singular test assert_reconciliation_zero enforces it.

with buckets as (
    select
        record_status,
        count(*) as n
    from {{ ref('stg_transactions_classified') }}
    group by record_status
),

raw as (
    select count(*) as n from {{ source('raw', 'raw_transactions') }}
)

select
    (select n from raw) as raw_count,
    coalesce((select n from buckets where record_status = 'valid'), 0) as valid_count,
    coalesce((select n from buckets where record_status = 'rejected'), 0) as rejected_count,
    coalesce((select n from buckets where record_status = 'duplicate'), 0) as duplicate_count,
    (select n from raw)
        - coalesce((select n from buckets where record_status = 'valid'), 0)
        - coalesce((select n from buckets where record_status = 'rejected'), 0)
        - coalesce((select n from buckets where record_status = 'duplicate'), 0)
        as difference
