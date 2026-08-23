with customers as (

    select * from {{ ref('dim_customer') }}

)

select
    city_id,
    city_name,
    country_id,
    country_name,

    count_if(is_active)       as active_customers,
    count_if(not is_active)   as inactive_customers,
    count(*)                  as total_customers,

    count(distinct store_id)  as stores_serving

from customers

group by
    city_id,
    city_name,
    country_id,
    country_name

order by inactive_customers desc, city_name
