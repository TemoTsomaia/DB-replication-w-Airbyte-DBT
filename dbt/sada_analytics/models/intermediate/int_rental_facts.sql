with rentals as (

    select * from {{ ref('stg_rental') }}

),

inventory as (

    select * from {{ ref('stg_inventory') }}

),

films as (

    select * from {{ ref('stg_film') }}

),

film_category as (

    select * from {{ ref('stg_film_category') }}

)

select
    rentals.rental_id,

    -- Foreign keys
    rentals.customer_id,
    rentals.staff_id,
    rentals.inventory_id,
    inventory.film_id,
    inventory.store_id,
    film_category.category_id,

    -- Dates (all Sakila, all 2005-05-24 .. 2006-02-14)
    rentals.rental_date,
    rentals.return_date,

    -- Duration measures. Computed from seconds rather than DATEDIFF('hour')
    -- because DATEDIFF truncates to whole units, which would bias every
    -- average downwards. Null - not zero - while a rental is still out.
    round(datediff('second', rentals.rental_date, rentals.return_date) / 3600.0, 2)
        as rental_duration_hours,
    round(datediff('second', rentals.rental_date, rentals.return_date) / 86400.0, 2)
        as rental_duration_days,

    rentals.return_date is not null             as is_returned,

    -- The contractual window from the film catalogue, for lateness.
    films.rental_duration_days                  as allowed_duration_days,

    case
        when rentals.return_date is null then null
        else datediff('second', rentals.rental_date, rentals.return_date) / 86400.0
             > films.rental_duration_days
    end                                         as is_returned_late,

    case
        when rentals.return_date is null then null
        else greatest(
                 0,
                 round(
                     datediff('second', rentals.rental_date, rentals.return_date) / 86400.0
                     - films.rental_duration_days,
                     2
                 )
             )
    end                                         as days_late

from rentals

-- Left joins throughout: a rental must survive into the fact table even if its
-- catalogue context is somehow missing. Verified 0 unmatched today, and
-- `assert_fact_rental_row_count_matches_source` fails the build if that changes.
left join inventory
    on inventory.inventory_id = rentals.inventory_id

left join films
    on films.film_id = inventory.film_id

left join film_category
    on film_category.film_id = inventory.film_id
