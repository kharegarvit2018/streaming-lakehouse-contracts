-- Singular invariant test: fails if any payment_id or winning event_id is settled more than once
-- in the Gold clearing fact table despite at-least-once Kafka/Redpanda broker replays.

with duplicate_payments as (
    select
        'DUPLICATE_PAYMENT_ID' as violation_type,
        payment_id as entity_key,
        count(*) as occurrence_count
    from {{ ref('fct_clearing_settlements') }}
    group by payment_id
    having count(*) > 1
),

duplicate_events as (
    select
        'DUPLICATE_EVENT_ID' as violation_type,
        event_id as entity_key,
        count(*) as occurrence_count
    from {{ ref('fct_clearing_settlements') }}
    group by event_id
    having count(*) > 1
)

select
    violation_type,
    entity_key,
    occurrence_count
from duplicate_payments
union all
select
    violation_type,
    entity_key,
    occurrence_count
from duplicate_events
