with source as (

    select * from {{ source('sakila', 'payment') }}

)

select
    payment_id,
    rental_id,

    customer_id,
    staff_id,

    cast(amount as number(10, 2)) as amount,
    payment_date,

    last_update                   as source_last_update

from source
