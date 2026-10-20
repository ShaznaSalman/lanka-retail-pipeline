{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='business_date',
    on_schema_change='fail'
) }}

-- One row per receipt line, typed, with duplicates removed. A re-sent or duplicated line keeps the copy that
-- was ingested last. Incremental runs rebuild the last few business dates to pick up late files.
with source as (
    select * from {{ source('bronze', 'sales_lines') }}
    {% if is_incremental() %}
    where _business_date >= (select max(business_date) from {{ this }}) - interval {{ var('incremental_lookback_days') }} day
    {% endif %}
),

ranked as (
    select
        *,
        row_number() over (
            partition by transaction_id, line_no
            order by _ingested_at desc, _file_sha256, _row_number desc
        ) as copy_rank
    from source
)

select
    transaction_id || '-' || line_no                         as sale_line_id,
    transaction_id,
    cast(line_no as integer)                                 as line_no,
    store_id,
    strptime(sold_at, '%Y-%m-%d %H:%M:%S')                   as sold_at,
    _business_date                                           as business_date,
    sku,
    cast(quantity as integer)                                as quantity,
    cast(unit_price_lkr as decimal(12, 2))                   as unit_price_lkr,
    cast(discount_lkr as decimal(12, 2))                     as discount_lkr,
    payment_method,
    nullif(customer_id, '')                                  as customer_id,
    _dq_warning                                              as dq_warning,
    _source_file                                             as source_file,
    _file_sha256                                             as source_file_sha256,
    _ingested_at                                             as ingested_at
from ranked
where copy_rank = 1
