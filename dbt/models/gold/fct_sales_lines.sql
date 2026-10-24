{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='sale_date',
    on_schema_change='fail'
) }}

-- Fact table: one row per receipt line, with LKR and USD amounts. Incremental: each run rebuilds the last
-- few days only (see var incremental_lookback_days), which keeps the daily run fast as history grows.
select
    sale_line_id,
    transaction_id,
    line_no,
    business_date                                         as sale_date,
    sold_at,
    hour(sold_at)                                         as sale_hour,
    store_id,
    sku,
    customer_id,
    customer_id is not null                               as is_loyalty_sale,
    payment_method,
    quantity,
    quantity < 0                                          as is_return,
    unit_price_lkr,
    discount_lkr,
    gross_sales_lkr,
    net_sales_lkr,
    cost_of_goods_lkr,
    net_sales_lkr - cost_of_goods_lkr                     as gross_margin_lkr,
    usd_lkr                                               as fx_usd_lkr,
    round(net_sales_lkr / usd_lkr, 2)                     as net_sales_usd,
    source_file,
    ingested_at
from {{ ref('int_sales_enriched') }}
{% if is_incremental() %}
where business_date >= (select max(sale_date) from {{ this }}) - interval {{ var('incremental_lookback_days') }} day
{% endif %}
