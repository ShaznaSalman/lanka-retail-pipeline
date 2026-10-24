select
    s.store_id,
    s.store_name,
    s.city,
    c.province,
    c.latitude,
    c.longitude,
    s.size_factor,
    s.opened_on,
    coalesce(cl.closed_days, 0)          as planned_closed_days
from {{ ref('stores') }} as s
left join {{ ref('cities') }} as c using (city)
left join (
    select store_id, sum(closed_to - closed_from + 1) as closed_days
    from {{ ref('store_closures') }}
    group by store_id
) as cl using (store_id)
