-- Every line's timestamp falls on its business date (the contract quarantines the ones that do not).
select sale_line_id
from {{ ref('fct_sales_lines') }}
where cast(sold_at as date) <> sale_date
