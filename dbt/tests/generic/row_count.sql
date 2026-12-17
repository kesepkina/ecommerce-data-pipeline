{% test row_count(model, min_value=1) %}

select count(*) as row_count
from {{ model }}
having count(*) < {{ min_value }}

{% endtest %}
