with payments as (

    select * from {{ ref('stg_payment') }}

),

rentals as (

    select * from {{ ref('int_rental_facts') }}

),

staff as (

    select * from {{ ref('stg_staff') }}

)

select
    -- Degenerate dimension / primary key
    payments.payment_id,

    -- Foreign keys. rental_id is nullable by design.
    payments.rental_id,
    payments.customer_id,
    payments.staff_id,

    -- Attributed through the cashier, so it survives a missing rental link.
    staff.store_id,

    -- Catalogue context, available only where the rental link exists.
    rentals.film_id,
    rentals.category_id,

    -- Date keys into dim_date
    to_number(to_char(payments.payment_date, 'YYYYMMDD'))  as payment_date_key,
    to_number(to_char(rentals.rental_date, 'YYYYMMDD'))    as rental_date_key,

    payments.payment_date,
    rentals.rental_date,

    -- Measures
    payments.amount,

    -- Days between the rental starting and being paid for. Null for orphans.
    datediff('day', rentals.rental_date, payments.payment_date)
        as days_from_rental_to_payment,

    -- False for exactly the 5 orphan payments.
    payments.rental_id is not null                         as has_linked_rental

from payments

left join rentals
    on rentals.rental_id = payments.rental_id

left join staff
    on staff.staff_id = payments.staff_id
