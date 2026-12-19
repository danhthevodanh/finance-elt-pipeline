-- One row per account (the latest version seen across batches).

with ranked as (

    select
        *,
        row_number() over (
            partition by account_id
            order by ingested_at desc
        ) as rn
    from {{ source('raw', 'raw_accounts') }}

)

select
    account_id,
    customer_name,
    country,
    account_tier,
    opened_date
from ranked
where rn = 1
