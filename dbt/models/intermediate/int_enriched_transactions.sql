{{
    config(materialized='ephemeral')
}}

/*
  int_enriched_transactions
  -------------------------
  Joins staged transactions with merchant and customer dimensions to produce a
  denormalised dataset ready for mart-layer aggregation and fact table creation.
  Computed running balances are included at this stage so that all mart models
  share a consistent definition.
*/

with transactions as (

    select * from {{ ref('stg_transactions') }}

),

merchants as (

    select
        merchant_id,
        merchant_name,
        category_code,
        category_name,
        category_group,
        country_code as merchant_country

    from {{ ref('stg_merchants') }}

),

customers as (

    select
        customer_id,
        first_name,
        last_name,
        country_code as customer_country,
        customer_since,
        tenure_days

    from {{ ref('stg_customers') }}

),

enriched as (

    select
        -- Transaction core
        t.transaction_id,
        t.transaction_at,
        t.transaction_date,
        t.transaction_type,
        t.status,
        t.currency,
        t.amount,
        t.is_high_value,
        t.card_last_four,
        t.description,
        t.correlation_id,

        -- Customer dimension
        t.customer_id,
        c.first_name                                         as customer_first_name,
        c.last_name                                          as customer_last_name,
        c.customer_country,
        c.customer_since,
        c.tenure_days,

        -- Merchant dimension (nullable — absent on transfers/withdrawals)
        t.merchant_id,
        m.merchant_name,
        m.category_code,
        m.category_name,
        m.category_group,
        m.merchant_country,

        -- Running balance per customer (ordered by event timestamp)
        sum(
            case
                when t.transaction_type in ('purchase', 'withdrawal', 'transfer')
                then t.amount * -1
                when t.transaction_type in ('deposit', 'refund')
                then t.amount
                else 0
            end
        ) over (
            partition by t.customer_id
            order by t.transaction_at
            rows between unbounded preceding and current row
        )                                                    as running_balance,

        -- Pipeline metadata
        t._loaded_at,
        t._source_file

    from transactions t
    left join merchants m on t.merchant_id = m.merchant_id
    left join customers c on t.customer_id = c.customer_id

)

select * from enriched
