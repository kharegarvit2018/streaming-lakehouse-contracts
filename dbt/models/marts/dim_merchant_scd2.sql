{{
    config(
        materialized='table',
        contract={'enforced': true}
    )
}}

with snapshot_history as (
    select
        coalesce(
            cast(dbt_scd_id as varchar),
            md5(concat(cast(merchant_id as varchar), '|', cast(dbt_valid_from as varchar)))
        ) as merchant_sk,
        cast(merchant_id as varchar) as merchant_id,
        cast(merchant_legal_name as varchar) as merchant_legal_name,
        cast(mcc_code as varchar) as mcc_code,
        cast(jurisdiction_code as varchar) as jurisdiction_code,
        cast(kyb_status as varchar) as kyb_status,
        cast(risk_tier as varchar) as risk_tier,
        cast(mdr_bps as integer) as mdr_bps,
        cast(rolling_reserve_bps as integer) as rolling_reserve_bps,
        cast(dbt_valid_from as timestamp) as valid_from,
        cast(dbt_valid_to as timestamp) as valid_to,
        cast(case when dbt_valid_to is null then true else false end as boolean) as is_current
    from {{ ref('snp_merchant_risk_scd2') }}
)

select
    merchant_sk,
    merchant_id,
    merchant_legal_name,
    mcc_code,
    jurisdiction_code,
    kyb_status,
    risk_tier,
    mdr_bps,
    rolling_reserve_bps,
    valid_from,
    valid_to,
    is_current
from snapshot_history
