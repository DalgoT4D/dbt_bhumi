{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with assessment_totals as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        lower(nullif(btrim(student_id::text), '')) as student_id,
        lower(nullif(btrim(round_id::text), '')) as round_id,
        -- how the overall score was worked out, e.g. "average"
        lower(nullif(regexp_replace(btrim(method::text), '\s+', '_', 'g'), '')) as method,
        -- only casts plain numbers (e.g. 26.67), anything else becomes NULL
        case
            when btrim(percentage::text) ~ '^-?\d+(\.\d+)?$' then btrim(percentage::text)::numeric
        end as percentage,
        case
            when btrim(subjects_marked::text) ~ '^\d+$' then btrim(subjects_marked::text)::integer
        end as subjects_marked,
        case
            when btrim(subjects_counted::text) ~ '^\d+$' then btrim(subjects_counted::text)::integer
        end as subjects_counted,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Assessment_Totals') }}
)

select
    id,
    student_id,
    round_id,
    method,
    percentage,
    subjects_marked,
    subjects_counted,
    tenant_id,
    created_at,
    updated_at
from assessment_totals
where
    id is not null
    and student_id is not null
