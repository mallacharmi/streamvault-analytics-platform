{% macro generate_surrogate_key(column_list) %}
    {#
        Returns a MD5 hash of the concatenated column values, null-safe.
        Usage: {{ generate_surrogate_key(['col1', 'col2']) }}
        Implements using md5(cast(coalesce(...) as varchar) || '-' || ...) pattern.
        Does NOT use dbt_utils — implemented from scratch.
    #}
    md5(
        {% for col in column_list %}
            cast(coalesce(cast({{ col }} as varchar), '_null_') as varchar)
            {% if not loop.last %} || '-' || {% endif %}
        {% endfor %}
    )
{% endmacro %}
