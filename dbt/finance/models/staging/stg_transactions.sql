-- The clean, deduplicated transaction feed: one row per transaction_id, every
-- row passing the data-quality rules. This is what the marts build on.

select
    transaction_id,
    account_id,
    txn_date,
    currency,
    amount,
    merchant,
    txn_type,
    batch_date,
    ingested_at
from {{ ref('stg_transactions_classified') }}
where record_status = 'valid'
