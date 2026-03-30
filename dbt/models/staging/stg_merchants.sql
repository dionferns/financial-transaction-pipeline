{{
    config(
        materialized='view',
        schema='STAGING'
    )
}}

/*
  stg_merchants
  -------------
  Cleans raw merchant reference data and joins with the merchant_categories seed
  to resolve MCC codes into human-readable category names.
*/

with source as (

    select * from {{ source('raw', 'raw_merchants') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by merchant_id
            order by _loaded_at desc
        ) as _row_num

    from source

),

enriched as (

    select
        d.merchant_id::varchar(64)                               as merchant_id,
        initcap(trim(d.merchant_name))::varchar(255)             as merchant_name,
        upper(trim(d.category_code))::varchar(10)                as category_code,
        upper(trim(d.country_code))::varchar(2)                  as country_code,
        try_cast(d.onboarded_at as date)                         as onboarded_at,
        mc.category_name::varchar(255)                           as category_name,
        mc.category_group::varchar(100)                          as category_group,
        d._loaded_at::timestamp_ntz                              as _loaded_at,
        current_timestamp()                                      as _dbt_updated_at

    from deduplicated d
    left join {{ ref('merchant_categories') }} mc
        on d.category_code = mc.category_code

    where d._row_num = 1
      and d.merchant_id is not null
      and d.merchant_name is not null

)

select * from enriched
