{{
    config(
        materialized='table',
        schema='ANALYTICS',
        cluster_by=['transaction_date']
    )
}}

/*
  agg_daily_merchant_volume
  -------------------------
  Daily transaction volume and value aggregated per merchant. Covers only
  authorised and settled transactions. Used for daily settlement reporting,
  merchant health dashboards, and anomaly detection on daily volume spikes.
*/

with fct as (

    select * from {{ ref('fct_transactions') }}
    where status in ('authorised', 'settled')
      and transaction_type = 'purchase'

)

select
    merchant_id,
    merchant_name,
    category_code,
    category_name,
    category_group,
    merchant_country,
    transaction_date,

    -- Volume metrics
    count(*)                                                         as transaction_count,
    count(distinct customer_id)                                      as unique_customers,
    sum(amount)                                                      as total_amount,
    avg(amount)                                                      as avg_transaction_amount,
    min(amount)                                                      as min_transaction_amount,
    max(amount)                                                      as max_transaction_amount,

    -- Risk signals
    sum(case when is_high_value      then 1 else 0 end)              as high_value_count,
    sum(case when is_cross_border    then 1 else 0 end)              as cross_border_count,
    sum(case when risk_score >= 2    then 1 else 0 end)              as elevated_risk_count,

    current_timestamp()                                              as _dbt_updated_at

from fct
group by 1, 2, 3, 4, 5, 6, 7
