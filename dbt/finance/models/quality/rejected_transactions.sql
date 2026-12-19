-- The rows that failed a data-quality rule, kept with their reason so they can
-- be inspected or sent back to the source team instead of silently dropped.

select
    transaction_id,
    account_id,
    txn_date,
    currency,
    amount,
    reject_reason,
    batch_date,
    ingested_at
from {{ ref('stg_transactions_classified') }}
where record_status = 'rejected'
