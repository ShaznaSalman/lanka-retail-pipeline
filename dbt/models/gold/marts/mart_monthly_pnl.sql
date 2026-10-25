-- Monthly profit and loss per store. Operating costs are monthly budgets prorated by the days the store
-- was open, so a new store or a closure does not distort its month.
with sales as (
    select
        store_id,
        date_trunc('month', sale_date)::date             as month,
        count(distinct sale_date)                         as trading_days,
        sum(net_sales_lkr)                                as net_revenue_lkr,
        sum(cost_of_goods_lkr)                            as cost_of_goods_lkr,
        sum(net_sales_usd)                                as net_revenue_usd
    from {{ ref('fct_sales_lines') }}
    group by all
),

costs as (
    select store_id, sum(monthly_cost_lkr) as monthly_opex_lkr
    from {{ ref('store_monthly_costs') }}
    group by store_id
),

pnl as (
    select
        s.*,
        s.net_revenue_lkr - s.cost_of_goods_lkr                                              as gross_profit_lkr,
        round(c.monthly_opex_lkr * s.trading_days / day(last_day(s.month)), 2)               as operating_costs_lkr
    from sales as s
    join costs as c using (store_id)
)

select
    *,
    gross_profit_lkr - operating_costs_lkr                                                   as operating_profit_lkr,
    round((gross_profit_lkr - operating_costs_lkr) / nullif(net_revenue_lkr, 0), 4)          as operating_margin_pct
from pnl
