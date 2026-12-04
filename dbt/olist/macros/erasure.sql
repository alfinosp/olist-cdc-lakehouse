{#
    Right to erasure in the warehouse (ADR 0005).

    olist.retention writes hard-deleted keys to bronze/_erasure_log and purges them
    from Bronze. Silver is incremental, so it would keep its copy of those rows; this
    post-hook removes them on the next run. Gold is a full rebuild from Silver.

    A key re-created after the delete has a newer _source_ts than erased_through and
    is kept.
#}

{% macro erasure_log_path() -%}
    {{ env_var('LAKE_ROOT') }}/bronze/_erasure_log
{%- endmacro %}


{# True once olist.retention has written the log at least once. #}
{% macro erasure_log_exists() %}
    {% if not execute %}{{ return(false) }}{% endif %}
    {% set query %}
        select count(*) from glob('{{ erasure_log_path() }}/_delta_log/*.json')
    {% endset %}
    {{ return(run_query(query).columns[0].values()[0] > 0) }}
{% endmacro %}


{# Erased keys of one source table: _pk and the newest erased_through. #}
{% macro erased_keys(source_table) -%}
    select _pk, max(erased_through) as erased_through
    from delta_scan('{{ erasure_log_path() }}')
    where source_table = '{{ source_table }}'
    group by _pk
{%- endmacro %}


{#
    Post-hook. Defaults fit Silver (slv_<table>, keyed by _pk, versioned by _source_ts);
    the SCD2 snapshot passes its own key and version columns.
#}
{% macro purge_erased(source_table=none, key_column='_pk', version_column='_source_ts') %}
    {% set source_table = source_table or this.identifier | replace('slv_', '', 1) %}
    {% if erasure_log_exists() %}
        delete from {{ this }}
        where exists (
            select 1
            from ({{ erased_keys(source_table) }}) as e
            where e._pk = {{ this }}.{{ key_column }}
              and {{ this }}.{{ version_column }} <= e.erased_through
        )
    {% else %}
        select 1  -- no erasure log yet, nothing to purge
    {% endif %}
{% endmacro %}
