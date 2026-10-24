select
    sku,
    product_name,
    category,
    list_price_lkr,
    unit_cost_lkr,
    round(1 - unit_cost_lkr / list_price_lkr, 3)       as list_margin_pct
from {{ ref('products') }}
