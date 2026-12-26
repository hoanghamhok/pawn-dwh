{# Generic test: every row satisfies a condition. #}
{% test expression(model, condition) %}
    select * from {{ model }} where not coalesce({{ condition }}, false)
{% endtest %}
