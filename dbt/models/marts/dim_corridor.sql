{{
    config(
        materialized='table',
        contract={'enforced': true}
    )
}}

with canonical_corridors as (
    select 'AED-INR' as corridor_id, 'AED' as origin_currency, 'INR' as settlement_currency
    union all
    select 'EUR-GBP' as corridor_id, 'EUR' as origin_currency, 'GBP' as settlement_currency
    union all
    select 'GBP-EUR' as corridor_id, 'GBP' as origin_currency, 'EUR' as settlement_currency
    union all
    select 'SGD-INR' as corridor_id, 'SGD' as origin_currency, 'INR' as settlement_currency
    union all
    select 'USD-EUR' as corridor_id, 'USD' as origin_currency, 'EUR' as settlement_currency
    union all
    select 'EUR-USD' as corridor_id, 'EUR' as origin_currency, 'USD' as settlement_currency
    union all
    select 'AED-USD' as corridor_id, 'AED' as origin_currency, 'USD' as settlement_currency
    union all
    select 'GBP-INR' as corridor_id, 'GBP' as origin_currency, 'INR' as settlement_currency
),

observed_corridors as (
    select distinct
        corridor_id,
        currency as origin_currency,
        settlement_currency
    from {{ ref('stg_payments') }}
),

merged_corridors as (
    select
        corridor_id,
        origin_currency,
        settlement_currency,
        row_number() over (partition by corridor_id order by origin_currency) as rn
    from (
        select corridor_id, origin_currency, settlement_currency from canonical_corridors
        union all
        select corridor_id, origin_currency, settlement_currency from observed_corridors
    ) as combined
)

select
    cast(corridor_id as varchar) as corridor_id,
    cast(origin_currency as varchar) as origin_currency,
    cast(settlement_currency as varchar) as settlement_currency,
    cast(
        case
            when corridor_id in ('EUR-GBP', 'GBP-EUR', 'EUR-USD', 'USD-EUR') then 'PSD3_SEPA'
            when corridor_id in ('AED-INR', 'AED-USD') then 'CBUAE_RBI_IPP'
            when corridor_id = 'SGD-INR' then 'MAS_RBI_FAST'
            when corridor_id = 'GBP-INR' then 'FCA_PSR'
            else 'GLOBAL_SWIFT_ISO20022'
        end as varchar
    ) as regulatory_regime,
    cast(
        case
            when corridor_id in ('AED-INR', 'EUR-GBP', 'GBP-EUR', 'SGD-INR') then true
            else false
        end as boolean
    ) as instant_rail_eligible,
    cast(
        case
            when corridor_id in ('AED-INR', 'SGD-INR') then 1
            when corridor_id in ('EUR-GBP', 'GBP-EUR') then 2
            else 24
        end as integer
    ) as standard_settlement_sla_hours,
    cast(
        case
            when corridor_id in ('EUR-GBP', 'GBP-EUR') then 150
            when corridor_id in ('AED-INR', 'SGD-INR') then 225
            else 300
        end as integer
    ) as liquidity_haircut_bps
from merged_corridors
where rn = 1
