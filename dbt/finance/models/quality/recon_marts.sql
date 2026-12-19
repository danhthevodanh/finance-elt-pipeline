-- Value reconciliation between the clean staging feed and the fact table.
-- Because every valid transaction has an FX rate for its date, the fact table
-- must keep the exact same row count and the exact same original-currency total
-- as staging. Both diffs must be 0 (enforced by assert_marts_reconciliation_zero).

with staging as (
    select
        count(*) as row_count,
        sum(amount) as total_amount
    from {{ ref('stg_transactions') }}
),

marts as (
    select
        count(*) as row_count,
        sum(amount_original) as total_amount
    from {{ ref('fct_transactions') }}
)

select
    staging.row_count as staging_count,
    marts.row_count as marts_count,
    staging.row_count - marts.row_count as count_diff,
    staging.total_amount as staging_amount,
    marts.total_amount as marts_amount,
    staging.total_amount - marts.total_amount as amount_diff
from staging, marts
