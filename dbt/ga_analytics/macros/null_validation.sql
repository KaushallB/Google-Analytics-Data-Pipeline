{% macro null_validation(expression) -%}
    CASE
        WHEN {{ expression }} IS NULL
          OR LOWER(TRIM({{ expression }}::VARCHAR)) IN (
              '',
              'not available in demo dataset'
          )
        THEN 'Unknown'
        ELSE TRIM({{ expression }}::VARCHAR)
    END
{%- endmacro %}
