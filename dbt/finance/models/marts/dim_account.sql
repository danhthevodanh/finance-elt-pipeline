-- Account dimension (current attributes). Historical tier changes are tracked
-- separately by the account_snapshot (SCD Type 2).

select
    account_id,
    customer_name,
    country,
    account_tier,
    opened_date
from {{ ref('stg_accounts') }}
