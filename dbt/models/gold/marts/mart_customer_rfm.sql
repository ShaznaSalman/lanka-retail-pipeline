-- Recency, frequency and monetary value per loyalty member, scored in quintiles (5 = best).
with base as (
    select
        customer_id,
        max(sale_date)                                         as last_purchase_date,
        count(distinct transaction_id)                         as frequency,
        sum(net_sales_lkr)                                     as monetary_lkr
    from {{ ref('fct_sales_lines') }}
    where customer_id is not null
    group by customer_id
),

scored as (
    select
        *,
        (select max(sale_date) from {{ ref('fct_sales_lines') }}) - last_purchase_date   as recency_days,
        ntile(5) over (order by last_purchase_date)                                     as r_score,
        ntile(5) over (order by frequency)                                              as f_score,
        ntile(5) over (order by monetary_lkr)                                           as m_score
    from base
)

select
    s.*,
    case
        when r_score >= 4 and f_score >= 4 then 'Champions'
        when r_score >= 3 and f_score >= 3 then 'Loyal'
        when r_score >= 4 and f_score <= 2 then 'New or occasional'
        when r_score <= 2 and f_score >= 3 then 'At risk'
        else 'Hibernating'
    end                                                                     as segment,
    c.home_store_id,
    c.marketing_opt_in
from scored as s
left join {{ ref('stg_customers') }} as c using (customer_id)
