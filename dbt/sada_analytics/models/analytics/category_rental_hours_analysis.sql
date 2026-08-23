with rental_context as (

    select
        customers.city_name,
        films.category_id,
        films.category_name,
        rentals.rental_duration_hours

    from {{ ref('fact_rental') }} as rentals

    inner join {{ ref('dim_customer') }} as customers
        on customers.customer_id = rentals.customer_id

    inner join {{ ref('dim_film') }} as films
        on films.film_id = rentals.film_id

),

hours_by_group_and_category as (

    select
        'Cities starting with "a"'                        as city_group,
        category_id,
        category_name,

        count(*)                                         as rental_count,
        count(rental_duration_hours)                     as returned_rental_count,
        round(sum(rental_duration_hours), 2)             as total_rental_hours,
        round(avg(rental_duration_hours), 2)             as avg_rental_hours,
        count(distinct city_name)                        as cities_in_group

    from rental_context
    where lower(city_name) like 'a%'
    group by category_id, category_name

    union all

    select
        'Cities containing "-"'                          as city_group,
        category_id,
        category_name,

        count(*)                                         as rental_count,
        count(rental_duration_hours)                     as returned_rental_count,
        round(sum(rental_duration_hours), 2)             as total_rental_hours,
        round(avg(rental_duration_hours), 2)             as avg_rental_hours,
        count(distinct city_name)                        as cities_in_group

    from rental_context
    where city_name like '%-%'
    group by category_id, category_name

)

select
    city_group,

    category_id,
    category_name,

    total_rental_hours,
    avg_rental_hours,
    rental_count,
    returned_rental_count,
    cities_in_group

from hours_by_group_and_category

qualify rank() over (partition by city_group order by total_rental_hours desc) = 1

order by city_group
