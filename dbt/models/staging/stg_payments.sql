{{ config(materialized='view') }}

with source_payments as (
    select
        cast(payment_id as varchar) as payment_id,
        cast(event_id as varchar) as event_id,
        cast(merchant_id as varchar) as merchant_id,
        cast(payer_account_hash as varchar) as payer_account_hash,
        upper(trim(cast(corridor as varchar))) as corridor_id,
        upper(trim(cast(currency as varchar))) as currency,
        upper(trim(cast(settlement_currency as varchar))) as settlement_currency,
        cast(amount_minor as bigint) as amount_minor,
        {{ cents_to_major('amount_minor', 'currency') }} as amount_major,
        upper(trim(cast(status as varchar))) as settlement_status,
        upper(trim(cast(payment_rail as varchar))) as payment_rail,
        cast(coalesce(fraud_score, 0.0) as decimal(6, 4)) as fraud_score,
        cast(event_ts as timestamp) as event_ts,
        cast(ingested_at as timestamp) as ingested_at
    from {{ source('aegispay_silver', 'cleared_payments') }}
    where payment_id is not null
      and amount_minor > 0
)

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
from source_payments
