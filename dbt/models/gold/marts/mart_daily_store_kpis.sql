-- One row per store and trading day: the numbers a store manager reads every morning.
with lines as (
    select * from {{ ref('fct_sales_lines') }}
),

daily as (
    select
        store_id,
        sale_date,
        count(distinct transaction_id)                                              as transactions,
        count(*)                                                                    as lines,
        sum(quantity)                                                               as units,
        sum(gross_sales_lkr)                                                        as gross_sales_lkr,
        sum(discount_lkr)                                                           as discount_lkr,
        sum(net_sales_lkr)                                                          as net_revenue_lkr,
        sum(cost_of_goods_lkr)                                                      as cost_of_goods_lkr,
        sum(gross_margin_lkr)                                                       as gross_margin_lkr,
        sum(net_sales_usd)                                                          as net_revenue_usd,
        count(distinct transaction_id) filter (where is_loyalty_sale)               as loyalty_transactions,
        count(*) filter (where is_return)                                           as return_lines,
        count(distinct transaction_id) filter (where payment_method = 'Cash')       as cash_transactions,
        count(distinct transaction_id) filter (where payment_method = 'LankaQR')    as lankaqr_transactions,
        any_value(fx_usd_lkr)                                                       as fx_usd_lkr
    from lines
    group by all
)

select
    d.*,
    round(d.net_revenue_lkr / nullif(d.transactions, 0), 2)              as avg_basket_lkr,
    round(d.gross_margin_lkr / nullif(d.net_revenue_lkr, 0), 4)          as gross_margin_pct,
    round(d.loyalty_transactions / nullif(d.transactions, 0), 4)         as loyalty_share,
    s.city,
    w.precipitation_mm,
    w.rain_band,
    w.temp_max_c
from daily as d
left join {{ ref('dim_store') }} as s using (store_id)
left join {{ ref('stg_weather') }} as w on w.city = s.city and w.weather_date = d.sale_date
