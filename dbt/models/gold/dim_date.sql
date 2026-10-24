select
    cast(d as date)                                  as date_day,
    year(d)                                          as year,
    quarter(d)                                       as quarter,
    month(d)                                         as month,
    strftime(d, '%B')                                as month_name,
    strftime(d, '%Y-%m')                             as year_month,
    weekofyear(d)                                    as iso_week,
    isodow(d)                                        as iso_day_of_week,
    strftime(d, '%A')                                as day_name,
    isodow(d) in (6, 7)                              as is_weekend,
    month(d) = 4 and day(d) between 12 and 15        as is_new_year_season,
    month(d) = 12                                    as is_december
from generate_series(date '2024-01-01', date '2027-12-31', interval 1 day) as t(d)
