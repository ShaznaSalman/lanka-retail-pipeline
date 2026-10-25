-- How rain relates to store traffic. Each store-day's transactions are indexed against that store's average
-- for the same weekday in the same month, which removes size, weekday and seasonal effects before comparing.
-- Note: the sales are simulated with a rain effect built in (see docs), so this mart checks that the sources are
-- joined correctly; with real POS data the same model measures the real effect.
with indexed as (
    select
        store_id,
        city,
        sale_date,
        rain_band,
        precipitation_mm,
        transactions,
        transactions / avg(transactions) over (
            partition by store_id, isodow(sale_date), date_trunc('month', sale_date)
        )                                                                     as traffic_index
    from {{ ref('mart_daily_store_kpis') }}
    where rain_band <> 'unknown'
)

select
    rain_band,
    count(*)                                         as store_days,
    round(avg(precipitation_mm), 1)                  as avg_precipitation_mm,
    round(avg(traffic_index), 3)                     as avg_traffic_index,
    round(avg(traffic_index) - 1, 3)                 as traffic_vs_normal
from indexed
group by rain_band
order by min(precipitation_mm)
