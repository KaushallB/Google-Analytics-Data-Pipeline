{% macro generate_surrogate_key(expressions) -%}
    md5(to_json(array_construct(
        {%- for expression in expressions %}
            to_varchar({{ expression }})
            {% if not loop.last %},{% endif %}
        {%- endfor %}
    )))
{%- endmacro %}
