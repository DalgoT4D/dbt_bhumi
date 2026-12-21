{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with assessment_marks as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        lower(nullif(btrim(student_id::text), '')) as student_id,
        lower(nullif(btrim(round_id::text), '')) as round_id,
        lower(nullif(btrim(assessment_subject_id::text), '')) as assessment_subject_id,
        -- only casts plain numbers (e.g. 33.33), anything else becomes NULL
        case
            when btrim(marks_obtained::text) ~ '^-?\d+(\.\d+)?$' then btrim(marks_obtained::text)::numeric
        end as marks_obtained,
        case
            when btrim(max_marks::text) ~ '^-?\d+(\.\d+)?$' then btrim(max_marks::text)::numeric
        end as max_marks,
        case
            when btrim(percentage::text) ~ '^-?\d+(\.\d+)?$' then btrim(percentage::text)::numeric
        end as percentage,
        lower(nullif(btrim(scale::text), '')) as scale,
        -- collapses double spaces ("At  Grade Level" -> "At Grade Level")
        nullif(regexp_replace(btrim(level::text), '\s+', ' ', 'g'), '') as level,
        case
            when btrim(assessed_grade_level::text) ~ '^\d+$' then btrim(assessed_grade_level::text)::integer
        end as assessed_grade_level,
        lower(nullif(btrim(relative_score_key::text), '')) as relative_score_key,
        nullif(regexp_replace(btrim(relative_score_label::text), '\s+', ' ', 'g'), '') as relative_score_label,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Assessment_Marks') }}
)

select
    id,
    student_id,
    round_id,
    assessment_subject_id,
    marks_obtained,
    max_marks,
    percentage,
    scale,
    level,
    assessed_grade_level,
    relative_score_key,
    relative_score_label,
    tenant_id,
    created_at,
    updated_at
from assessment_marks
where
    id is not null
    and student_id is not null
