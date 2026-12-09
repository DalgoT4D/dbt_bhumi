{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with topics as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        -- collapses double spaces inside names ("Water  Cycle" -> "Water Cycle")
        nullif(regexp_replace(btrim(name::text), '\s+', ' ', 'g'), '') as name,
        lower(nullif(btrim(project_id::text), '')) as project_id,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        case
            when btrim(deleted_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(deleted_at::text)::timestamptz
        end as deleted_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Topics') }}
)

select
    id,
    name,
    project_id,
    tenant_id,
    created_at,
    updated_at,
    deleted_at
from topics
where
    id is not null
    and name is not null
