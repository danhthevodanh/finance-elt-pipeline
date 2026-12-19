-- Classify every raw transaction row into exactly one bucket so the reconciliation
-- downstream is exact:  raw = valid + rejected + duplicate.
--   duplicate : a repeated transaction_id (the source re-delivered the row)
--   rejected  : fails a data-quality rule (null currency / null or non-positive amount)
--   valid     : everything else — the rows that flow into the marts

with raw as (

    select * from {{ source('raw', 'raw_transactions') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by transaction_id
            order by ingested_at
        ) as occurrence_no
    from raw

)

select
    transaction_id,
    account_id,
    txn_date,
    currency,
    cast(amount as decimal(18, 2)) as amount,
    merchant,
    txn_type,
    batch_date,
    ingested_at,
    occurrence_no,
    case
        when occurrence_no > 1 then 'duplicate'
        when currency is null then 'rejected'
        when amount is null then 'rejected'
        when amount <= 0 then 'rejected'
        else 'valid'
    end as record_status,
    case
        when occurrence_no > 1 then 'duplicate_transaction_id'
        when currency is null then 'null_currency'
        when amount is null then 'null_amount'
        when amount <= 0 then 'non_positive_amount'
    end as reject_reason
from ranked
