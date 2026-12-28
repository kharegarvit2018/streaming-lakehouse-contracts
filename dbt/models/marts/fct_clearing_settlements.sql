{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='payment_id',
        on_schema_change='fail',
        contract={'enforced': true}
    )
}}

with pit_enriched as (
    select
        payment_id,
        event_id,
        merchant_id,
        merchant_sk,
        corridor_id,
        currency,
        settlement_currency,
        payment_rail,
        settlement_status,
        merchant_risk_tier_at_event,
        applied_mdr_bps,
        gross_amount_minor,
        fee_amount_minor,
        reserve_holdback_minor,
        net_settlement_minor,
        gross_amount_major,
        gross_amount_usd,
        event_ts,
        settlement_date,
        ingested_at,
        row_number() over (
            partition by payment_id
            order by event_ts desc, ingested_at desc
        ) as dedup_rn
    from {{ ref('int_payments_pit_enriched') }}
    {% if is_incremental() %}
    where ingested_at >= (
        select coalesce(max(ingested_at), cast('1970-01-01 00:00:00' as timestamp))
        from {{ this }}
    )
    {% endif %}
)

select
    cast(payment_id as varchar) as payment_id,
    cast(event_id as varchar) as event_id,
    cast(merchant_id as varchar) as merchant_id,
    cast(merchant_sk as varchar) as merchant_sk,
    cast(corridor_id as varchar) as corridor_id,
    cast(currency as varchar) as currency,
    cast(settlement_currency as varchar) as settlement_currency,
    cast(payment_rail as varchar) as payment_rail,
    cast(settlement_status as varchar) as settlement_status,
    cast(merchant_risk_tier_at_event as varchar) as merchant_risk_tier_at_event,
    cast(applied_mdr_bps as integer) as applied_mdr_bps,
    cast(gross_amount_minor as bigint) as gross_amount_minor,
    cast(fee_amount_minor as bigint) as fee_amount_minor,
    cast(reserve_holdback_minor as bigint) as reserve_holdback_minor,
    cast(net_settlement_minor as bigint) as net_settlement_minor,
    cast(gross_amount_major as decimal(18, 4)) as gross_amount_major,
    cast(gross_amount_usd as decimal(18, 4)) as gross_amount_usd,
    cast(event_ts as timestamp) as event_ts,
    cast(settlement_date as date) as settlement_date,
    cast(ingested_at as timestamp) as ingested_at
from pit_enriched
where dedup_rn = 1
