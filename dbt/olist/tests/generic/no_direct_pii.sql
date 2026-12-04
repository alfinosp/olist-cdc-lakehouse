{#
    Model-level test for Gold: fails when the model has a column whose name is tagged
    meta.pii = direct or free_text on any model in the project (Silver tags them).
    Tag a column once in YAML and every Gold model carrying this test keeps it out.
#}
{% test no_direct_pii(model) %}
{% set blocked = [] %}
{% if execute %}
    {% for node in graph.nodes.values() if node.resource_type == 'model' %}
        {% for col in node.columns.values() %}
            {% set pii = (col.config.meta or {}).get('pii') or (col.meta or {}).get('pii') %}
            {% if pii in ['direct', 'free_text'] and col.name not in blocked %}
                {% do blocked.append(col.name) %}
            {% endif %}
        {% endfor %}
    {% endfor %}
{% endif %}

{% if blocked %}
select column_name
from information_schema.columns
where table_schema = '{{ model.schema }}'
  and table_name = '{{ model.identifier }}'
  and column_name in ({% for c in blocked %}'{{ c }}'{% if not loop.last %}, {% endif %}{% endfor %})
{% else %}
-- No tags found means the YAML or this test broke; fail rather than pass silently.
select 'no meta.pii tags found in the project' as column_name
{% endif %}
{% endtest %}
