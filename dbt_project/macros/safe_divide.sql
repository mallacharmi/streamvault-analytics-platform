{% macro safe_divide(numerator, denominator, default_value=0) %}
    {#
        Returns numerator/denominator, or default_value if denominator is 0 or NULL.
        Usage: {{ safe_divide('total_cancelled', 'total_orders') }}
    #}
    CASE
        WHEN ({{ denominator }}) IS NULL OR ({{ denominator }}) = 0
        THEN {{ default_value }}
        ELSE ({{ numerator }})::NUMERIC / ({{ denominator }})::NUMERIC
    END
{% endmacro %}
