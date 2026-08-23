with revenue as (

    select * from {{ ref('fact_revenue') }}

),

films as (

    select * from {{ ref('dim_film') }}

),

revenue_by_category as (

    select
        films.category_id,
        films.category_name,

        sum(revenue.amount)                 as total_revenue,
        count(*)                            as payment_count,
        count(distinct revenue.rental_id)   as rental_count,
        round(avg(revenue.amount), 2)       as avg_revenue_per_payment

    from revenue

    inner join films
        on films.film_id = revenue.film_id

    group by
        films.category_id,
        films.category_name

)

select
    category_id,
    category_name,

    total_revenue,
    payment_count,
    rental_count,
    avg_revenue_per_payment

from revenue_by_category

qualify rank() over (order by total_revenue desc) = 1
