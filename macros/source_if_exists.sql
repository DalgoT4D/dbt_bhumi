{#
    source_if_exists(source_name, table_name, fallback_columns)

    Selects every column of a declared source table when that table exists in the warehouse,
    and otherwise returns ZERO rows with the column names and types given in fallback_columns,
    so the calling model still builds (empty) instead of failing the whole pipeline run.

    Use it only for a source whose sync is known to be not yet landing data, never as a
    general safety net: an empty build is silent, so a model that should be full but reads a
    misnamed table would go unnoticed. A warning is logged on every run that falls back, and
    the calling model's schema.yml should carry a warn-severity row-count test as well.

    fallback_columns: an ordered mapping of source column name -> Postgres type, covering at
    least every column the calling model reads. Names are quoted, so keep the source's exact
    case (e.g. 'sessionDefaultChannelGrouping').

    The source() call is made unconditionally so dbt still records the lineage edge.
#}

{% macro source_if_exists(source_name, table_name, fallback_columns) %}
    {%- set src = source(source_name, table_name) -%}
    {%- set rel = none -%}
    {%- if execute -%}
        {%- set rel = adapter.get_relation(
            database=src.database,
            schema=src.schema,
            identifier=src.identifier
        ) -%}
    {%- endif -%}

    {%- if rel is not none -%}
        select * from {{ src }}
    {%- else -%}
        {%- if execute -%}
            {{ log(
                "WARNING: source " ~ source_name ~ "." ~ table_name ~ " (" ~ src
                ~ ") does not exist yet; " ~ model.name ~ " is built with zero rows.",
                info=True
            ) }}
        {%- endif %}
        select
        {%- for column_name, data_type in fallback_columns.items() %}
            null::{{ data_type }} as {{ adapter.quote(column_name) }}{{ "," if not loop.last }}
        {%- endfor %}
        where false
    {%- endif -%}
{% endmacro %}
