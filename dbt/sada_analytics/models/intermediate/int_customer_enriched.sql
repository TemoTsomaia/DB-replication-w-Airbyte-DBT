with customers as (

    select * from {{ ref('stg_customer') }}

),

addresses as (

    select * from {{ ref('stg_address') }}

),

cities as (

    select * from {{ ref('stg_city') }}

),

countries as (

    select * from {{ ref('stg_country') }}

)

select
    customers.customer_id,

    customers.customer_first_name,
    customers.customer_last_name,
    customers.customer_full_name,
    customers.email,
    customers.is_active,
    customers.customer_created_at,

    customers.store_id,

    addresses.address_id,
    addresses.address_line_1,
    addresses.address_line_2,
    addresses.district,
    addresses.postal_code,
    addresses.phone,

    cities.city_id,
    cities.city_name,

    countries.country_id,
    countries.country_name

from customers

left join addresses
    on addresses.address_id = customers.address_id

left join cities
    on cities.city_id = addresses.city_id

left join countries
    on countries.country_id = cities.country_id
