-- No sales may be recorded on a day the store was closed or before it opened.
select f.store_id, f.sale_date
from {{ ref('fct_sales_lines') }} as f
join {{ ref('dim_store') }} as s using (store_id)
left join {{ ref('store_closures') }} as c
    on c.store_id = f.store_id and f.sale_date between c.closed_from and c.closed_to
where f.sale_date < s.opened_on or c.store_id is not null
