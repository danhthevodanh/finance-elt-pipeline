-- Date dimension covering the span of the transaction feed.

with bounds as (
    select
        min(txn_date) as min_date,
        max(txn_date) as max_date
    from {{ ref('stg_transactions') }}
),

days as (
    select cast(d as date) as date_day
    from bounds,
         generate_series(
             cast(bounds.min_date as timestamp),
             cast(bounds.max_date as timestamp),
             interval '1' day
         ) as g(d)
)

select
    date_day,
    extract(year from date_day) as year,
    extract(month from date_day) as month,
    extract(day from date_day) as day_of_month,
    strftime(date_day, '%Y-%m') as year_month,
    isodow(date_day) as iso_day_of_week,
    (isodow(date_day) in (6, 7)) as is_weekend
from days
