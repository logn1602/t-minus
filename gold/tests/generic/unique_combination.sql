{% test unique_combination(model, columns) %}
-- Rows sharing the same values in all of columns. Passes when none do.
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
