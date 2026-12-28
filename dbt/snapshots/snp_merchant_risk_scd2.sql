{% snapshot snp_merchant_risk_scd2 %}

{{
    config(
        target_schema='snapshots',
        unique_key='merchant_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

select
    cast(merchant_id as varchar) as merchant_id,
    trim(cast(merchant_legal_name as varchar)) as merchant_legal_name,
    cast(mcc_code as varchar) as mcc_code,
    upper(trim(cast(jurisdiction_code as varchar))) as jurisdiction_code,
    upper(trim(cast(kyb_status as varchar))) as kyb_status,
    upper(trim(cast(risk_tier as varchar))) as risk_tier,
    cast(mdr_bps as integer) as mdr_bps,
    cast(coalesce(rolling_reserve_bps, 100) as integer) as rolling_reserve_bps,
    cast(updated_at as timestamp) as updated_at
from {{ source('aegispay_silver', 'merchants_changelog') }}
where merchant_id is not null

{% endsnapshot %}
