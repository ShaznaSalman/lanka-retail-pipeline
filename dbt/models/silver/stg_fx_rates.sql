-- Exchange rates as published, one row per date that has a rate (gaps are filled in int_fx_daily_filled).
select
    rate_date,
    usd_lkr,
    usd_inr,
    usd_eur,
    usd_gbp,
    1.0 / usd_lkr         as lkr_usd,
    source,
    fetched_at
from {{ source('bronze', 'fx_rates') }}
where usd_lkr is not null
