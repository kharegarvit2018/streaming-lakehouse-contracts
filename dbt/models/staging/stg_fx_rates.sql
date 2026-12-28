{{ config(materialized='view') }}

select
    cast(rate_id as varchar) as rate_id,
    upper(trim(cast(base_currency as varchar))) as base_currency,
    upper(trim(cast(quote_currency as varchar))) as quote_currency,
    concat(
        upper(trim(cast(base_currency as varchar))),
        '-',
        upper(trim(cast(quote_currency as varchar)))
    ) as currency_pair,
    cast(mid_rate as decimal(18, 8)) as mid_rate,
    cast(coalesce(spread_bps, 10) as integer) as spread_bps,
    cast(effective_ts as timestamp) as effective_ts
from {{ source('aegispay_silver', 'fx_rates_ticks') }}
where rate_id is not null
  and mid_rate > 0
