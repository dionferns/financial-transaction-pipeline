{{
    config(materialized='ephemeral')
}}

/*
  int_flagged_transactions
  ------------------------
  Applies rule-based fraud / anomaly signals to the enriched transaction set.
  Results feed the fct_transactions mart and can be consumed by downstream
  alerting systems.

  Flag definitions
  ----------------
  is_high_value        : Amount exceeds the configurable high_value_threshold var.
  is_cross_border      : Customer country differs from merchant country.
  is_rapid_succession  : More than 5 transactions from the same customer within
                         any rolling 10-minute window.
  is_round_amount      : Amount is a round number (e.g. 100.00, 500.00) — a
                         common indicator of money mule or structuring activity.
*/

with enriched as (

    select * from {{ ref('int_enriched_transactions') }}

),

rapid_succession as (

    select
        transaction_id,
        count(*) over (
            partition by customer_id
            order by transaction_at
            range between interval '10 minutes' preceding and current row
        ) as txn_count_10min

    from enriched

),

flagged as (

    select
        e.*,

        -- Flag: high-value transaction
        e.is_high_value,

        -- Flag: cross-border (customer country != merchant country)
        case
            when e.merchant_country is not null
             and e.customer_country != e.merchant_country
            then true
            else false
        end                                                          as is_cross_border,

        -- Flag: rapid succession
        case
            when r.txn_count_10min > 5
            then true
            else false
        end                                                          as is_rapid_succession,

        -- Flag: round amount (last two decimal digits are zero)
        case
            when (e.amount * 100) % 100 = 0
            then true
            else false
        end                                                          as is_round_amount,

        -- Composite risk score (0-4, one point per flag)
        (
            case when e.is_high_value              then 1 else 0 end
          + case when e.merchant_country is not null
                  and e.customer_country != e.merchant_country
                 then 1 else 0 end
          + case when r.txn_count_10min > 5        then 1 else 0 end
          + case when (e.amount * 100) % 100 = 0   then 1 else 0 end
        )                                                            as risk_score

    from enriched e
    left join rapid_succession r using (transaction_id)

)

select * from flagged
