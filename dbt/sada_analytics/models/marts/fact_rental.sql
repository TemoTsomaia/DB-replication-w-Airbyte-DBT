with rentals as (

    select * from {{ ref('int_rental_facts') }}

)

select
    -- Degenerate dimension / primary key
    rental_id,

    -- Foreign keys
    customer_id,
    film_id,
    category_id,
    inventory_id,
    staff_id,
    store_id,

    -- Date keys into dim_date. Null return_date_key means still out.
    to_number(to_char(rental_date, 'YYYYMMDD')) as rental_date_key,
    to_number(to_char(return_date, 'YYYYMMDD')) as return_date_key,

    rental_date,
    return_date,

    -- Measures
    rental_duration_hours,
    rental_duration_days,
    allowed_duration_days,
    days_late,

    -- Flags
    is_returned,
    is_returned_late

from rentals
