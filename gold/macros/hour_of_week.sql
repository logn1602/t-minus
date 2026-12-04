{#- ADR 0003, decision 8: the Boston local clock hour of a timestamptz in the
    week, Monday 00:00 to 01:00 is 0 and Sunday 23:00 to 24:00 is 167. -#}
{% macro hour_of_week(ts) -%}
((isodow(timezone('America/New_York', {{ ts }})) - 1) * 24
    + hour(timezone('America/New_York', {{ ts }})))
{%- endmacro %}
