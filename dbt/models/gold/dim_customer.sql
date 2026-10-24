-- Loyalty members (pseudonymised) with their purchase history summary.
select
    c.customer_id,
    c.email_sha256,
    c.home_store_id,
    c.signup_date,
    c.marketing_opt_in,
    min(f.sale_date)                                   as first_purchase_date,
    max(f.sale_date)                                   as last_purchase_date,
    count(distinct f.transaction_id)                   as lifetime_transactions,
    coalesce(sum(f.net_sales_lkr), 0)                  as lifetime_net_sales_lkr
from {{ ref('stg_customers') }} as c
left join {{ ref('fct_sales_lines') }} as f using (customer_id)
group by all
