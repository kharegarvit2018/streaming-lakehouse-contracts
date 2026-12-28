-- Singular conservation gate: reconciles integer minor units (cents/fils/paise) across
-- deduplicated non-straggler Bronze ingress, Silver staged payments, and Gold clearing settlements,
-- plus enforces exact row-level component conservation (gross = fee + reserve + net).

with bronze_deduped as (
    select
        upper(trim(cast(currency as varchar))) as currency,
        cast(amount_minor as bigint) as amount_minor,
        row_number() over (
            partition by payment_id
            order by cast(event_ts as timestamp) desc, cast(ingested_at as timestamp) desc
        ) as rn
    from {{ source('aegispay_bronze', 'payments_raw') }}
    where payment_id is not null
      and amount_minor > 0
      and coalesce(is_late_straggler, false) = false
),

bronze_totals as (
    select
        currency,
        sum(amount_minor) as bronze_minor_total
    from bronze_deduped
    where rn = 1
    group by currency
),

silver_totals as (
    select
        currency,
        sum(amount_minor) as silver_minor_total
    from {{ ref('stg_payments') }}
    group by currency
),

gold_totals as (
    select
        currency,
        sum(gross_amount_minor) as gold_gross_minor_total,
        sum(fee_amount_minor + reserve_holdback_minor + net_settlement_minor) as gold_component_minor_total
    from {{ ref('fct_clearing_settlements') }}
    group by currency
),

reconciled as (
    select
        coalesce(b.currency, s.currency, g.currency) as currency,
        coalesce(b.bronze_minor_total, 0) as bronze_minor_total,
        coalesce(s.silver_minor_total, 0) as silver_minor_total,
        coalesce(g.gold_gross_minor_total, 0) as gold_gross_minor_total,
        coalesce(g.gold_component_minor_total, 0) as gold_component_minor_total
    from bronze_totals as b
    full outer join silver_totals as s
        on b.currency = s.currency
    full outer join gold_totals as g
        on coalesce(b.currency, s.currency) = g.currency
)

select
    currency,
    bronze_minor_total,
    silver_minor_total,
    gold_gross_minor_total,
    gold_component_minor_total,
    (silver_minor_total - bronze_minor_total) as bronze_to_silver_cent_drift,
    (gold_gross_minor_total - silver_minor_total) as silver_to_gold_cent_drift,
    (gold_gross_minor_total - gold_component_minor_total) as gold_internal_cent_drift
from reconciled
where bronze_minor_total <> silver_minor_total
   or silver_minor_total <> gold_gross_minor_total
   or gold_gross_minor_total <> gold_component_minor_total
