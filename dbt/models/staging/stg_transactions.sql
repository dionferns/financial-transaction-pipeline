{{
    config(
        materialized='view',
        schema='STAGING'
    )
}}

/*
  stg_transactions
  ----------------
  Cleans and type-casts raw transaction events. Deduplicates on transaction_id,
  keeping the most recently ingested record. Excludes declined transactions from
  downstream aggregation models (they are still visible here for audit purposes).
*/

with source as (

    select * from {{ source('raw', 'raw_transactions') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by transaction_id
            order by _loaded_at desc
        ) as _row_num

    from source

),

cleaned as (

    select
        -- Keys
        transaction_id::varchar(36)                                  as transaction_id,
        customer_id::varchar(64)                                     as customer_id,
        merchant_id::varchar(64)                                     as merchant_id,

        -- Attributes
        lower(trim(transaction_type))                                as transaction_type,
        try_cast(amount as numeric(18, 2))                           as amount,
        upper(trim(currency))                                        as currency,
        lower(trim(status))                                          as status,

        -- Timestamps
        try_cast(timestamp as timestamp_ntz)                         as transaction_at,
        date(try_cast(timestamp as timestamp_ntz))                   as transaction_date,

        -- Derived flags
        case
            when try_cast(amount as numeric(18, 2)) > {{ var('high_value_threshold') }}
            then true
            else false
        end                                                          as is_high_value,

        -- Metadata
        card_last_four::varchar(4)                                   as card_last_four,
        description::varchar(500)                                    as description,
        correlation_id::varchar(64)                                  as correlation_id,
        _loaded_at::timestamp_ntz                                    as _loaded_at,
        _source_file::varchar(255)                                   as _source_file,

        -- dbt watermark
        current_timestamp()                                          as _dbt_updated_at

    from deduplicated
    where _row_num = 1
      and transaction_id is not null
      and customer_id is not null
      and try_cast(amount as numeric(18, 2)) > 0

)

select * from cleaned
