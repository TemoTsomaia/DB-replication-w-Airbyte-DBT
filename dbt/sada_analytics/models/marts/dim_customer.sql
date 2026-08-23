with customers as (

    select * from {{ ref('int_customer_enriched') }}

),

stores as (

    select * from {{ ref('stg_store') }}

),

store_managers as (

    select
        staff_id,
        staff_full_name

    from {{ ref('stg_staff') }}

)

select
    customers.customer_id,

    customers.customer_first_name,
    customers.customer_last_name,
    customers.customer_full_name,
    customers.email,

    customers.address_id,
    customers.address_line_1,
    customers.address_line_2,
    customers.district,
    customers.postal_code,
    customers.phone,

    customers.city_id,
    customers.city_name,
    customers.country_id,
    customers.country_name,

    customers.store_id,
    store_managers.staff_full_name as store_manager_name,

    customers.is_active,
    customers.customer_created_at

from customers

left join stores
    on stores.store_id = customers.store_id

left join store_managers
    on store_managers.staff_id = stores.manager_staff_id
