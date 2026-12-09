{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with attendance as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        lower(nullif(btrim(student_id::text), '')) as student_id,
        lower(nullif(btrim(session_id::text), '')) as session_id,
        case
            when btrim(grade::text) ~ '^\d+$' then btrim(grade::text)::integer
        end as grade,
        upper(nullif(regexp_replace(btrim(section::text), '\s+', ' ', 'g'), '')) as section,
        lower(nullif(btrim(status::text), '')) as status,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(recorded_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(recorded_at::text)::timestamptz
        end as recorded_at,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        lower(nullif(btrim(created_by::text), '')) as created_by,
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
    from {{ source('mis_raw_data', 'Attendance') }}
)

select
    id,
    student_id,
    session_id,
    grade,
    section,
    status,
    recorded_at,
    tenant_id,
    created_by,
    created_at,
    updated_at,
    deleted_at
from attendance
where
    id is not null
    and student_id is not null
    and session_id is not null
