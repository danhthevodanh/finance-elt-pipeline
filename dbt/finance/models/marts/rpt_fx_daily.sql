{{ config(materialized='view') }}

-- Q2: how FX rates moved over the window, indexed to the first day so the chart
-- shows relative movement (a proxy for how much FX swings affected EUR values).

with daily as (
    select rate_date, currency, rate_per_eur
    from {{ ref('stg_fx_rates') }}
    where currency <> 'EUR'
),

first_rate as (
    select currency, rate_per_eur as base_rate
    from daily
    qualify row_number() over (partition by currency order by rate_date) = 1
)

select
    d.rate_date,
    d.currency,
    d.rate_per_eur,
    round(100.0 * (d.rate_per_eur / f.base_rate - 1), 3) as pct_change_from_start
from daily d
inner join first_rate f on f.currency = d.currency
order by d.rate_date, d.currency
