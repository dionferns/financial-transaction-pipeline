{{
    config(
        materialized='table',
        schema='ANALYTICS',
        cluster_by=['transaction_date', 'customer_id']
    )
}}

/*
  fct_transactions
  ----------------
  The primary fact table for financial transaction analysis. Combines enriched
  transaction data with fraud flags and running balances. Clustered by date and
  customer_id to optimise range-scan queries in Snowflake.

  Excluded statuses: 'declined' transactions are excluded from the fact table
  to keep aggregations clean; they are available in the staging layer.
*/

with flagged as (

    select * from {{ ref('int_flagged_transactions') }}
    where status != 'declined'

)

select
    -- Grain: one row per transaction
    transaction_id,
    transaction_at,
    transaction_date,

    -- Dimensions
    customer_id,
    customer_first_name,
    customer_last_name,
    customer_country,
    customer_since,
    tenure_days,

    merchant_id,
    merchant_name,
    category_code,
    category_name,
    category_group,
    merchant_country,

    -- Measures
    transaction_type,
    status,
    currency,
    amount,
    running_balance,

    -- Fraud / risk signals
    is_high_value,
    is_cross_border,
    is_rapid_succession,
    is_round_amount,
    risk_score,

    -- Metadata
    card_last_four,
    description,
    correlation_id,
    _loaded_at,
    _source_file,
    current_timestamp()          as _dbt_updated_at

from flagged
