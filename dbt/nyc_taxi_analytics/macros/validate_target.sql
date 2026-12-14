
{% macro validate_target() %}

    {% set expected_target = 'portfolio' %}
    {% set expected_project = 'stellar-polymer-513812-r1' %}
    {% set expected_dataset = 'nyc_taxi_analytics' %}
    {% set expected_location = 'us-central1' %}

    {% if target.name != expected_target %}
        {{ exceptions.raise_compiler_error(
            "Unsafe dbt target: " ~ target.name
            ~ ". Expected target: " ~ expected_target
            ~ ". Use --target portfolio."
        ) }}
    {% endif %}

    {% if target.project != expected_project %}
        {{ exceptions.raise_compiler_error(
            "Unexpected Google Cloud project: "
            ~ target.project
        ) }}
    {% endif %}

    {% if target.dataset != expected_dataset %}
        {{ exceptions.raise_compiler_error(
            "Unexpected BigQuery dataset: "
            ~ target.dataset
        ) }}
    {% endif %}

    {% if target.location != expected_location %}
        {{ exceptions.raise_compiler_error(
            "Unexpected BigQuery location: "
            ~ target.location
        ) }}
    {% endif %}

    {% do log(
        "Target safety validation passed: "
        ~ target.project ~ "." ~ target.dataset,
        info=true
    ) %}

{% endmacro %}
