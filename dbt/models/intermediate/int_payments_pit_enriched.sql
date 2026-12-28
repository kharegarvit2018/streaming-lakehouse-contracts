{{ config(materialized='ephemeral') }}

with payments as (
    select
        payment_id,
        event_id,
        merchant_id,
        payer_account_hash,
        corridor_id,
        currency,
        settlement_currency,
        amount_minor,
        amount_major,
        settlement_status,
        payment_rail,
        fraud_score,
        event_ts,
        ingested_at
    from {{ ref('stg_payments') }}
),

merchant_scd2 as (
    select
        coalesce(
            cast(dbt_scd_id as varchar),
            md5(concat(cast(merchant_id as varchar), '|', cast(dbt_valid_from as varchar)))
        ) as merchant_sk,
        merchant_id,
        merchant_legal_name,
        mcc_code,
        jurisdiction_code,
        kyb_status,
        risk_tier,
        mdr_bps,
        rolling_reserve_bps,
        cast(dbt_valid_from as timestamp) as dbt_valid_from,
        cast(dbt_valid_to as timestamp) as dbt_valid_to
    from {{ ref('snp_merchant_risk_scd2') }}
),

pit_merchant_joined as (
    select
        p.payment_id,
        p.event_id,
        p.merchant_id,
        coalesce(
            m.merchant_sk,
            md5(concat(p.merchant_id, '|UNMATCHED'))
        ) as merchant_sk,
        p.payer_account_hash,
        p.corridor_id,
        p.currency,
        p.settlement_currency,
        p.amount_minor as gross_amount_minor,
        p.amount_major as gross_amount_major,
        p.settlement_status,
        p.payment_rail,
        p.fraud_score,
        coalesce(m.risk_tier, 'MEDIUM') as merchant_risk_tier_at_event,
        coalesce(m.mdr_bps, {{ var('default_mdr_bps', 150) }}) as applied_mdr_bps,
        coalesce(m.rolling_reserve_bps, {{ var('default_reserve_bps', 100) }}) as applied_reserve_bps,
        p.event_ts,
        p.ingested_at
    from payments as p
    left join merchant_scd2 as m
        on p.merchant_id = m.merchant_id
        and p.event_ts >= m.dbt_valid_from
        and (p.event_ts < m.dbt_valid_to or m.dbt_valid_to is null)
),

fx_candidates as (
    select
        pm.payment_id,
        case
            when pm.currency = 'USD' then cast(1.0 as decimal(18, 8))
            else coalesce(fx.mid_rate, cast(1.0 as decimal(18, 8)))
        end as fx_rate_to_usd,
        row_number() over (
            partition by pm.payment_id
            order by fx.effective_ts desc
        ) as fx_rn
    from pit_merchant_joined as pm
    left join {{ ref('stg_fx_rates') }} as fx
        on pm.currency = fx.base_currency
        and fx.quote_currency = 'USD'
        and fx.effective_ts <= pm.event_ts
),

asof_fx as (
    select
        payment_id,
        fx_rate_to_usd
    from fx_candidates
    where fx_rn = 1
),

accounting_enriched as (
    select
        pm.payment_id,
        pm.event_id,
        pm.merchant_id,
        pm.merchant_sk,
        pm.payer_account_hash,
        pm.corridor_id,
        pm.currency,
        pm.settlement_currency,
        pm.settlement_status,
        pm.payment_rail,
        pm.fraud_score,
        pm.merchant_risk_tier_at_event,
        pm.applied_mdr_bps,
        pm.applied_reserve_bps,
        pm.gross_amount_minor,
        cast(round((pm.gross_amount_minor * pm.applied_mdr_bps) / 10000.0, 0) as bigint) as fee_amount_minor,
        cast(round((pm.gross_amount_minor * pm.applied_reserve_bps) / 10000.0, 0) as bigint) as reserve_holdback_minor,
        pm.gross_amount_major,
        fx.fx_rate_to_usd,
        cast(round(pm.gross_amount_major * fx.fx_rate_to_usd, 4) as decimal(18, 4)) as gross_amount_usd,
        pm.event_ts,
        cast(pm.event_ts as date) as settlement_date,
        pm.ingested_at
    from pit_merchant_joined as pm
    inner join asof_fx as fx
        on pm.payment_id = fx.payment_id
)

select
    payment_id,
    event_id,
    merchant_id,
    merchant_sk,
    payer_account_hash,
    corridor_id,
    currency,
    settlement_currency,
    settlement_status,
    payment_rail,
    fraud_score,
    merchant_risk_tier_at_event,
    applied_mdr_bps,
    applied_reserve_bps,
    gross_amount_minor,
    fee_amount_minor,
    reserve_holdback_minor,
    cast(gross_amount_minor - fee_amount_minor - reserve_holdback_minor as bigint) as net_settlement_minor,
    gross_amount_major,
    fx_rate_to_usd,
    gross_amount_usd,
    event_ts,
    settlement_date,
    ingested_at
from accounting_enriched
