-- Latest record per loyalty member. Contains no direct personal data: the email is a salted hash.
with ranked as (
    select
        *,
        row_number() over (partition by customer_id order by _ingested_at desc) as copy_rank
    from {{ source('bronze', 'customers') }}
)

select
    customer_id,
    email_sha256,
    home_store_id,
    cast(signup_date as date)               as signup_date,
    marketing_opt_in = 'Y'                  as marketing_opt_in,
    _ingested_at                            as ingested_at
from ranked
where copy_rank = 1
