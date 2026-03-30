{{
    config(
        materialized='table',
        schema='ANALYTICS',
        cluster_by=['spending_month']
    )
}}

/*
  agg_customer_spending
  ---------------------
  Monthly spending summary per customer across all purchase transactions.
  Used for customer-facing spend reports, budget insights features, and
  risk-based customer segmentation upstream of credit decisioning models.
*/

with fct as (

    select * from {{ ref('fct_transactions') }}
    where status in ('authorised', 'settled')
      and transaction_type in ('purchase', 'withdrawal')

)

select
    customer_id,
    customer_first_name,
    customer_last_name,
    customer_country,
    tenure_segment,

    -- Month grain
    date_trunc('month', transaction_date)                            as spending_month,

    -- Spending metrics
    count(*)                                                         as transaction_count,
    sum(amount)                                                      as total_spend,
    avg(amount)                                                      as avg_spend_per_transaction,
    max(amount)                                                      as largest_single_transaction,
    count(distinct merchant_id)                                      as unique_merchants_visited,
    count(distinct category_code)                                    as unique_categories,

    -- Dominant spend category (highest total spend)
    {{ dbt_utils.safe_divide('sum(amount)', 'count(*)') }}           as spend_per_day_equivalent,

    -- Risk indicators
    sum(case when is_high_value      then 1 else 0 end)              as high_value_count,
    sum(case when is_cross_border    then 1 else 0 end)              as cross_border_count,
    max(risk_score)                                                  as max_risk_score_in_month,

    current_timestamp()                                              as _dbt_updated_at

from fct
group by 1, 2, 3, 4, 5, 6
