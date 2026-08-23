with event_dates as (

    select cast(rental_date as date) as event_date
    from {{ ref('int_rental_facts') }}

    union all

    select cast(return_date as date)
    from {{ ref('int_rental_facts') }}
    where return_date is not null

    union all

    select cast(payment_date as date)
    from {{ ref('stg_payment') }}

),

calendar_bounds as (

    select
        date_trunc('year', min(event_date))::date as start_date,
        last_day(max(event_date), 'year')         as end_date

    from event_dates

),

-- Generous upper bound (~54 years of days) trimmed back to the real end date
-- below. GENERATOR needs a constant rowcount, so it cannot be sized from the
-- bounds directly.
date_spine as (

    select
        dateadd('day', seq4(), (select start_date from calendar_bounds)) as date_day

    from table(generator(rowcount => 20000))

)

select
    to_number(to_char(date_day, 'YYYYMMDD'))            as date_key,
    date_day,

    year(date_day)                                      as year_number,
    quarter(date_day)                                   as quarter_number,
    'Q' || quarter(date_day)                            as quarter_name,
    month(date_day)                                     as month_number,
    monthname(date_day)                                 as month_name_short,
    to_char(date_day, 'YYYY-MM')                        as year_month,

    day(date_day)                                       as day_of_month,
    dayofyear(date_day)                                 as day_of_year,

    -- ISO numbering (1 = Monday .. 7 = Sunday) so the result does not depend on
    -- the session's WEEK_START parameter.
    dayofweekiso(date_day)                              as day_of_week_iso,
    dayname(date_day)                                   as day_name_short,
    weekofyear(date_day)                                as week_of_year,

    dayofweekiso(date_day) in (6, 7)                    as is_weekend,

    date_trunc('month', date_day)::date                 as month_start_date,
    last_day(date_day)                                  as month_end_date,
    date_day = last_day(date_day)                       as is_month_end

from date_spine

where date_day <= (select end_date from calendar_bounds)
