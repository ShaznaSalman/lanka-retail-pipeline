-- Model-ready features for forecasting store revenue: one row per store and day, only information known at the
-- end of that day (lags and trailing means), calendar and weather. Used by pipeline/forecast.py and notebooks.
with k as (
    select store_id, sale_date, net_revenue_lkr, transactions, precipitation_mm, temp_max_c, fx_usd_lkr
    from {{ ref('mart_daily_store_kpis') }}
)

select
    k.store_id,
    k.sale_date,
    k.net_revenue_lkr                                                                              as target_net_revenue_lkr,
    lag(k.net_revenue_lkr, 7) over w                                                               as revenue_lag_7,
    lag(k.net_revenue_lkr, 14) over w                                                              as revenue_lag_14,
    lag(k.net_revenue_lkr, 28) over w                                                              as revenue_lag_28,
    avg(k.net_revenue_lkr) over (w rows between 7 preceding and 1 preceding)                       as revenue_mean_prev_7,
    avg(k.net_revenue_lkr) over (w rows between 28 preceding and 1 preceding)                      as revenue_mean_prev_28,
    avg(k.transactions) over (w rows between 28 preceding and 1 preceding)                         as transactions_mean_prev_28,
    d.iso_day_of_week,
    d.month,
    d.is_weekend,
    d.is_new_year_season,
    d.is_december,
    k.precipitation_mm,
    k.temp_max_c,
    k.fx_usd_lkr,
    s.size_factor,
    k.sale_date - s.opened_on                                                                      as store_age_days
from k
join {{ ref('dim_date') }} as d on d.date_day = k.sale_date
join {{ ref('dim_store') }} as s using (store_id)
window w as (partition by k.store_id order by k.sale_date)
