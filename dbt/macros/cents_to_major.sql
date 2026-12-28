{#
  Cross-dialect ISO-4217 minor-unit (cents / fils / paise / pence) to major-unit scaling macro.
  Supports all 6 core AegisPay clearing currencies (AED, INR, EUR, GBP, USD, SGD = 10^2)
  plus 3-decimal Gulf currencies (BHD, KWD, OMR = 10^3) and 0-decimal currencies (JPY = 10^0)
  using pure ANSI DECIMAL arithmetic with zero IEEE-754 floating-point drift.
#}
{% macro cents_to_major(amount_minor_col, currency_col=none, precision=18, scale=4) -%}
    {%- if currency_col is none -%}
        round(
            cast({{ amount_minor_col }} as decimal({{ precision }}, {{ scale }}))
            / cast(100 as decimal({{ precision }}, {{ scale }})),
            {{ scale }}
        )
    {%- else -%}
        round(
            cast({{ amount_minor_col }} as decimal({{ precision }}, {{ scale }}))
            / case upper(trim({{ currency_col }}))
                when 'AED' then cast(100 as decimal({{ precision }}, {{ scale }}))
                when 'INR' then cast(100 as decimal({{ precision }}, {{ scale }}))
                when 'EUR' then cast(100 as decimal({{ precision }}, {{ scale }}))
                when 'GBP' then cast(100 as decimal({{ precision }}, {{ scale }}))
                when 'USD' then cast(100 as decimal({{ precision }}, {{ scale }}))
                when 'SGD' then cast(100 as decimal({{ precision }}, {{ scale }}))
                when 'BHD' then cast(1000 as decimal({{ precision }}, {{ scale }}))
                when 'KWD' then cast(1000 as decimal({{ precision }}, {{ scale }}))
                when 'OMR' then cast(1000 as decimal({{ precision }}, {{ scale }}))
                when 'JPY' then cast(1 as decimal({{ precision }}, {{ scale }}))
                else cast(100 as decimal({{ precision }}, {{ scale }}))
            end,
            {{ scale }}
        )
    {%- endif -%}
{%- endmacro %}
