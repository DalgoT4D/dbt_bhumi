{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with students as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        -- collapses double spaces inside names ("Ravi  Kumar" -> "Ravi Kumar")
        nullif(regexp_replace(btrim(first_name::text), '\s+', ' ', 'g'), '') as first_name,
        nullif(regexp_replace(btrim(last_name::text), '\s+', ' ', 'g'), '') as last_name,
        upper(nullif(btrim(gender_band::text), '')) as gender_band,
        lower(nullif(btrim(current_school_id::text), '')) as current_school_id,
        case
            when btrim(current_grade::text) ~ '^\d+$' then btrim(current_grade::text)::integer
        end as current_grade,
        upper(nullif(regexp_replace(btrim(current_section::text), '\s+', ' ', 'g'), '')) as current_section,
        -- JSON object ({"id": ..., "grade": 6, "status": "active", ...})
        case
            when btrim(current_academic_record::text) ~ '^\{' then btrim(current_academic_record::text)::jsonb
        end as current_academic_record,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Students') }}
)

select
    id,
    first_name,
    last_name,
    gender_band,
    current_school_id,
    current_grade,
    current_section,
    current_academic_record,
    tenant_id,
    created_at,
    updated_at
from students
where
    id is not null
    and first_name is not null
