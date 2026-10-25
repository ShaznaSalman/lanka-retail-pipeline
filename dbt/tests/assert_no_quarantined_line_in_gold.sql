-- A line rejected by the data contract must never reach gold (unless a valid copy of it was also received).
select q.transaction_id, q.line_no
from {{ source('bronze', 'sales_quarantine') }} as q
join {{ ref('fct_sales_lines') }} as f
    on f.transaction_id = q.transaction_id and cast(f.line_no as varchar) = q.line_no
where not exists (
    select 1 from {{ source('bronze', 'sales_lines') }} as s
    where s.transaction_id = q.transaction_id and s.line_no = q.line_no
)
