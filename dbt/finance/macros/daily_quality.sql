{#
  Daily row counts and error rate, computed straight from the classified
  staging feed. The quality gates use this (not the rpt_ view) so that they
  hang off stg_transactions_classified in the DAG: when a gate fails,
  `dbt build` skips everything downstream and bad data is never published.
#}
{% macro daily_quality() %}
    select
        txn_date,
        count(*) as total_count,
        round(100.0 * count(*) filter (where record_status <> 'valid') / count(*), 3)
            as error_rate_pct
    from {{ ref('stg_transactions_classified') }}
    group by txn_date
{% endmacro %}
