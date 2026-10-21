-- One rate for every calendar day: days without a published rate (weekends, late publication)
-- carry the last known rate forward, and say how old it is.
with spine as (
    select cast(d as date) as rate_date
    from generate_series(
        (select min(rate_date) from {{ ref('stg_fx_rates') }}),
        greatest((select max(rate_date) from {{ ref('stg_fx_rates') }}),
                 (select max(business_date) from {{ ref('stg_sales_lines') }})),
        interval 1 day
    ) as t(d)
)

select
    spine.rate_date,
    fx.usd_lkr,
    fx.lkr_usd,
    fx.usd_inr,
    fx.usd_eur,
    fx.usd_gbp,
    fx.rate_date                           as published_rate_date,
    spine.rate_date - fx.rate_date         as days_carried_forward
from spine
asof left join {{ ref('stg_fx_rates') }} as fx
    on spine.rate_date >= fx.rate_date
