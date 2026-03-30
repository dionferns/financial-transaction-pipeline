{{
    config(
        materialized='table',
        schema='ANALYTICS'
    )
}}

/*
  dim_customers
  -------------
  Customer dimension sourced from stg_customers. One row per unique customer.
  Enriched with country name and a bucketed tenure segment for easy segmentation.
*/

with customers as (

    select * from {{ ref('stg_customers') }}

),

country_codes as (

    select * from {{ ref('country_codes') }}

)

select
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    c.country_code,
    cc.country_name,
    c.customer_since,
    c.tenure_days,

    -- Bucketed tenure segment
    case
        when c.tenure_days < 90    then 'new'
        when c.tenure_days < 365   then 'established'
        when c.tenure_days < 730   then 'loyal'
        else                            'long_term'
    end                          as tenure_segment,

    current_timestamp()          as _dbt_updated_at

from customers c
left join country_codes cc on c.country_code = cc.country_code
