{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with assessment_subjects as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        lower(nullif(btrim(round_id::text), '')) as round_id,
        lower(nullif(btrim(subject_id::text), '')) as subject_id,
        lower(nullif(btrim(project_id::text), '')) as project_id,
        case
            when btrim(grade::text) ~ '^\d+$' then btrim(grade::text)::integer
        end as grade,
        -- period key ("baseline", "endline") in lower case, label ("Baseline", "Endline") in title case
        lower(nullif(regexp_replace(btrim(period::text), '\s+', ' ', 'g'), '')) as period,
        initcap(nullif(regexp_replace(btrim(period_label::text), '\s+', ' ', 'g'), '')) as period_label,
        -- academic year as "YYYY-YY"; also accepts "2026-2027", "2026/27" and "2026 - 27", anything else becomes NULL
        case
            when regexp_replace(academic_year::text, '\s+', '', 'g') ~ '^\d{4}[-/](\d{2}|\d{4})$'
                then
                    left(regexp_replace(academic_year::text, '\s+', '', 'g'), 4)
                    || '-'
                    || right(regexp_replace(academic_year::text, '\s+', '', 'g'), 2)
        end as academic_year,
        -- "grade_level" or "non_grade_level"
        lower(nullif(regexp_replace(btrim(assessment_type::text), '\s+', '_', 'g'), '')) as assessment_type,
        lower(nullif(btrim(scale::text), '')) as scale,
        -- only casts plain numbers (e.g. 100), anything else becomes NULL
        case
            when btrim(max_marks::text) ~ '^-?\d+(\.\d+)?$' then btrim(max_marks::text)::numeric
        end as max_marks,
        -- code like "BATGRD2026": spaces removed, upper case
        upper(nullif(regexp_replace(btrim(external_code::text), '\s+', '', 'g'), '')) as external_code,
        -- TRUE / FALSE flags; also accepts t/f, 1/0, yes/no, anything else becomes NULL
        case
            when lower(btrim(is_active::text)) in ('true', 't', '1', 'yes', 'y') then true
            when lower(btrim(is_active::text)) in ('false', 'f', '0', 'no', 'n') then false
        end as is_active,
        case
            when lower(btrim(include_in_overall::text)) in ('true', 't', '1', 'yes', 'y') then true
            when lower(btrim(include_in_overall::text)) in ('false', 'f', '0', 'no', 'n') then false
        end as include_in_overall,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        -- set when the row was replaced by a newer one; NULL means it is current
        case
            when btrim(deleted_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(deleted_at::text)::timestamptz
        end as deleted_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Assessment_Subjects') }}
)

select
    id,
    round_id,
    subject_id,
    project_id,
    grade,
    period,
    period_label,
    academic_year,
    assessment_type,
    scale,
    max_marks,
    external_code,
    is_active,
    include_in_overall,
    tenant_id,
    created_at,
    updated_at,
    deleted_at
from assessment_subjects
where id is not null
