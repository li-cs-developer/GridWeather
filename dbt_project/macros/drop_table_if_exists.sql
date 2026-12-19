{% macro drop_table_if_exists(schema, table) %}
    DROP TABLE {{ schema }}.{{ table }} IF EXISTS
{% endmacro %}