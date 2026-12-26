{# The day being processed, as a SQL date. #}
{% macro business_date() -%}
    '{{ var("business_date") }}'::date
{%- endmacro %}

{# Local calendar day of a timestamp, whatever the time zone of the session. #}
{% macro local_date(column) -%}
    ({{ column }} at time zone 'Asia/Ho_Chi_Minh')::date
{%- endmacro %}

{# Debt groups 1-5 by days past due, modelled on the State Bank of Vietnam's classification. Groups 3-5 are bad debt. #}
{% macro debt_group(days_past_due) -%}
    case
        when {{ days_past_due }} < 10 then 1
        when {{ days_past_due }} <= 90 then 2
        when {{ days_past_due }} <= 180 then 3
        when {{ days_past_due }} <= 360 then 4
        else 5
    end
{%- endmacro %}

{# One-way hash of a personal identifier: still joinable, no longer readable. #}
{% macro hash_pii(expression) -%}
    encode(sha256(convert_to('{{ env_var("PII_SALT", "local-dev-salt") }}' || {{ expression }}, 'UTF8')), 'hex')
{%- endmacro %}

{# The part of [a_from, a_to) that lies inside [b_from, b_to). #}
{% macro overlap(a_from, a_to, b_from, b_to) -%}
    greatest(0, least({{ a_to }}, {{ b_to }}) - greatest({{ a_from }}, {{ b_from }}))
{%- endmacro %}
