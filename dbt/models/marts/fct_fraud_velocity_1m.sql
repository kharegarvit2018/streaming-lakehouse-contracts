{{
    config(
        materialized='table',
        contract={'enforced': true}
    )
}}

with tumbling_1m as (
    select
        date_trunc('minute', event_ts) as window_start_ts,
        merchant_id,
        corridor_id,
        payer_account_hash,
        count(*) as tx_count_1m,
        sum(case when settlement_status = 'DECLINED' then 1 else 0 end) as declined_tx_count_1m,
        count(distinct payment_rail) as distinct_rails_1m,
        sum(gross_amount_minor) as total_amount_minor_1m,
        sum(gross_amount_usd) as total_amount_usd_1m,
        max(fraud_score) as max_fraud_score_1m,
        avg(fraud_score) as avg_fraud_score_1m
    from {{ ref('int_payments_pit_enriched') }}
    group by
        date_trunc('minute', event_ts),
        merchant_id,
        corridor_id,
        payer_account_hash
)

select
    cast(
        md5(
            concat(
                cast(window_start_ts as varchar),
                '|',
                merchant_id,
                '|',
                corridor_id,
                '|',
                payer_account_hash
            )
        ) as varchar
    ) as velocity_window_id,
    cast(window_start_ts as timestamp) as window_start_ts,
    cast(merchant_id as varchar) as merchant_id,
    cast(corridor_id as varchar) as corridor_id,
    cast(payer_account_hash as varchar) as payer_account_hash,
    cast(tx_count_1m as bigint) as tx_count_1m,
    cast(declined_tx_count_1m as bigint) as declined_tx_count_1m,
    cast(distinct_rails_1m as bigint) as distinct_rails_1m,
    cast(total_amount_minor_1m as bigint) as total_amount_minor_1m,
    cast(round(total_amount_usd_1m, 4) as decimal(18, 4)) as total_amount_usd_1m,
    cast(round(max_fraud_score_1m, 4) as decimal(6, 4)) as max_fraud_score_1m,
    cast(round(avg_fraud_score_1m, 4) as decimal(6, 4)) as avg_fraud_score_1m,
    cast(
        case
            when tx_count_1m >= 5
              or max_fraud_score_1m >= 0.8500
              or total_amount_usd_1m >= 25000.0000
            then true
            else false
        end as boolean
    ) as is_velocity_breach
from tumbling_1m
