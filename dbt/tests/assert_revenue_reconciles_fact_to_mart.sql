-- The daily mart must add up to the fact table, store by store and day by day.
with f as (
    select store_id, sale_date, sum(net_sales_lkr) as net from {{ ref('fct_sales_lines') }} group by all
)
select f.store_id, f.sale_date, f.net, m.net_revenue_lkr
from f
full outer join {{ ref('mart_daily_store_kpis') }} as m using (store_id, sale_date)
where m.net_revenue_lkr is null or f.net is null or abs(f.net - m.net_revenue_lkr) > 0.01
