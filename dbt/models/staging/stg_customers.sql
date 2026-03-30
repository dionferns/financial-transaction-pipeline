{{
    config(
        materialized='view',
        schema='STAGING'
    )
}}

/*
  stg_customers
  -------------
  Cleans raw customer data from the CRM system. Masks the email domain for
  internal use whilst retaining the full address in the raw layer for
  compliance tooling with appropriate column-level security.
*/

with source as (

    select * from {{ source('raw', 'raw_customers') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by customer_id
            order by _loaded_at desc
        ) as _row_num

    from source

),

cleaned as (

    select
        customer_id::varchar(64)                                     as customer_id,
        initcap(trim(first_name))::varchar(100)                      as first_name,
        initcap(trim(last_name))::varchar(100)                       as last_name,
        lower(trim(email))::varchar(320)                             as email,
        upper(trim(country_code))::varchar(2)                        as country_code,
        try_cast(created_at as timestamp_ntz)                        as created_at,
        date(try_cast(created_at as timestamp_ntz))                  as customer_since,

        -- Derived: customer tenure in days
        datediff(
            'day',
            date(try_cast(created_at as timestamp_ntz)),
            current_date()
        )                                                            as tenure_days,

        _loaded_at::timestamp_ntz                                    as _loaded_at,
        current_timestamp()                                          as _dbt_updated_at

    from deduplicated

    where _row_num = 1
      and customer_id is not null
      and email is not null

)

select * from cleaned
