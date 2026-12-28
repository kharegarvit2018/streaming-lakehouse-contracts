{{
    config(
        materialized='table',
        contract={'enforced': true}
    )
}}

with corridor_settlements as (
    select
        s.settlement_date,
        s.corridor_id,
        coalesce(c.regulatory_regime, 'GLOBAL_SWIFT_ISO20022') as regulatory_regime,
        coalesce(c.liquidity_haircut_bps, 300) as liquidity_haircut_bps,
        s.currency,
        s.merchant_risk_tier_at_event as merchant_risk_tier,
        s.settlement_status,
        s.gross_amount_minor,
        s.fee_amount_minor,
        s.reserve_holdback_minor,
        s.net_settlement_minor,
        s.gross_amount_usd,
        case s.merchant_risk_tier_at_event
            when 'CRITICAL' then 2.00
            when 'HIGH' then 1.50
            when 'MEDIUM' then 1.15
            else 1.00
        end as risk_capital_weight
    from {{ ref('fct_clearing_settlements') }} as s
    left join {{ ref('dim_corridor') }} as c
        on s.corridor_id = c.corridor_id
    where s.settlement_status <> 'DECLINED'
),

aggregated as (
    select
        settlement_date,
        corridor_id,
        regulatory_regime,
        liquidity_haircut_bps,
        currency,
        merchant_risk_tier,
        sum(case when settlement_status in ('CLEARED', 'SETTLED') then 1 else 0 end) as settled_tx_count,
        sum(case when settlement_status = 'PENDING_CLEARING' then 1 else 0 end) as pending_clearing_tx_count,
        sum(gross_amount_minor) as gross_volume_minor,
        sum(fee_amount_minor) as fee_revenue_minor,
        sum(reserve_holdback_minor) as rolling_reserve_pool_minor,
        sum(net_settlement_minor) as net_payable_minor,
        sum(
            case
                when settlement_status = 'PENDING_CLEARING' then gross_amount_usd
                else cast(0.0 as decimal(18, 4))
            end
        ) as unsettled_intraday_exposure_usd,
        sum(
            gross_amount_usd * (liquidity_haircut_bps / 10000.0) * risk_capital_weight
        ) as basel3_hqla_buffer_usd
    from corridor_settlements
    group by
        settlement_date,
        corridor_id,
        regulatory_regime,
        liquidity_haircut_bps,
        currency,
        merchant_risk_tier
)

select
    cast(
        md5(
            concat(
                cast(settlement_date as varchar),
                '|',
                corridor_id,
                '|',
                currency,
                '|',
                merchant_risk_tier
            )
        ) as varchar
    ) as exposure_key,
    cast(settlement_date as date) as settlement_date,
    cast(corridor_id as varchar) as corridor_id,
    cast(regulatory_regime as varchar) as regulatory_regime,
    cast(currency as varchar) as currency,
    cast(merchant_risk_tier as varchar) as merchant_risk_tier,
    cast(settled_tx_count as bigint) as settled_tx_count,
    cast(pending_clearing_tx_count as bigint) as pending_clearing_tx_count,
    cast(gross_volume_minor as bigint) as gross_volume_minor,
    cast(fee_revenue_minor as bigint) as fee_revenue_minor,
    cast(rolling_reserve_pool_minor as bigint) as rolling_reserve_pool_minor,
    cast(net_payable_minor as bigint) as net_payable_minor,
    cast(round(unsettled_intraday_exposure_usd, 4) as decimal(18, 4)) as unsettled_intraday_exposure_usd,
    cast(round(basel3_hqla_buffer_usd, 4) as decimal(18, 4)) as basel3_hqla_buffer_usd,
    cast(
        case
            when net_payable_minor <= 0 then 1.0000
            else round(
                cast(net_payable_minor + rolling_reserve_pool_minor as decimal(18, 4))
                / cast(net_payable_minor as decimal(18, 4)),
                4
            )
        end as decimal(10, 4)
    ) as psd3_safeguarding_ratio
from aggregated
