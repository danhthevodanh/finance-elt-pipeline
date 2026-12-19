-- SCD Type 2 history of accounts. The `check` strategy opens a new version of a
-- row whenever account_tier or country changes, so you can answer "what tier was
-- this account on the day of that transaction?" — a very common audit question.
--
-- On the first run it captures the current state of every account. Change a tier
-- in the source and run `dbt snapshot` again to see a second version appear.

{% snapshot account_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='account_id',
        strategy='check',
        check_cols=['account_tier', 'country']
    )
}}

select
    account_id,
    customer_name,
    country,
    account_tier,
    opened_date
from {{ ref('stg_accounts') }}

{% endsnapshot %}
