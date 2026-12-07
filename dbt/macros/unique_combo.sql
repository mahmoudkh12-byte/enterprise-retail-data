{# Generic test: the combination of the given columns is unique. #}
{# Kept local so the project does not need dbt_utils installed to run dbt test. #}
{% test unique_combo(model, combination_of_columns) %}

select
    {{ combination_of_columns | join(', ') }},
    count(*) as duplicate_row_count
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1

{% endtest %}
