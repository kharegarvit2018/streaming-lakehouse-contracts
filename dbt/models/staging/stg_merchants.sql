{{ config(materialized='view') }}

with ranked_merchants as (
    select
        cast(merchant_id as varchar) as merchant_id,
        trim(cast(merchant_legal_name as varchar)) as merchant_legal_name,
        cast(mcc_code as varchar) as mcc_code,
        upper(trim(cast(jurisdiction_code as varchar))) as jurisdiction_code,
        upper(trim(cast(kyb_status as varchar))) as kyb_status,
        upper(trim(cast(risk_tier as varchar))) as risk_tier,
        cast(mdr_bps as integer) as mdr_bps,
        cast(coalesce(rolling_reserve_bps, {{ var('default_reserve_bps', 100) }}) as integer) as rolling_reserve_bps,
        cast(updated_at as timestamp) as updated_at,
        row_number() over (
            partition by merchant_id
            order by cast(updated_at as timestamp) desc
        ) as rn
    from {{ source('aegispay_silver', 'merchants_changelog') }}
    where merchant_id is not null
)

select
    merchant_id,
    merchant_legal_name,
    mcc_code,
    jurisdiction_code,
    kyb_status,
    risk_tier,
    mdr_bps,
    rolling_reserve_bps,
    updated_at
from ranked_merchants
where rn = 1
