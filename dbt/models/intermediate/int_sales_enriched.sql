-- Sales lines with product cost, store, exchange rate and the day's weather in the store's city.
select
    s.sale_line_id,
    s.transaction_id,
    s.line_no,
    s.business_date,
    s.sold_at,
    s.store_id,
    st.city,
    s.sku,
    p.category,
    s.customer_id,
    s.payment_method,
    s.quantity,
    s.unit_price_lkr,
    s.discount_lkr,
    s.quantity * s.unit_price_lkr                                      as gross_sales_lkr,
    s.quantity * s.unit_price_lkr - s.discount_lkr                     as net_sales_lkr,
    s.quantity * p.unit_cost_lkr                                       as cost_of_goods_lkr,
    fx.usd_lkr,
    fx.days_carried_forward                                            as fx_days_carried_forward,
    w.precipitation_mm,
    w.rain_band,
    s.source_file,
    s.ingested_at
from {{ ref('stg_sales_lines') }} as s
left join {{ ref('products') }} as p on p.sku = s.sku
left join {{ ref('stores') }} as st on st.store_id = s.store_id
left join {{ ref('int_fx_daily_filled') }} as fx on fx.rate_date = s.business_date
left join {{ ref('stg_weather') }} as w on w.city = st.city and w.weather_date = s.business_date
