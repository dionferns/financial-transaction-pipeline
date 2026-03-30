{{
    config(
        materialized='table',
        schema='ANALYTICS'
    )
}}

/*
  dim_merchants
  -------------
  Merchant dimension sourced from stg_merchants. One row per unique merchant.
  Joined with country_codes seed to resolve country names.
*/

with merchants as (

    select * from {{ ref('stg_merchants') }}

),

country_codes as (

    select * from {{ ref('country_codes') }}

)

select
    m.merchant_id,
    m.merchant_name,
    m.category_code,
    m.category_name,
    m.category_group,
    m.country_code,
    cc.country_name,
    m.onboarded_at,
    current_timestamp()          as _dbt_updated_at

from merchants m
left join country_codes cc on m.country_code = cc.country_code
