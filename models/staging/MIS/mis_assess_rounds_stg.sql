{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with assessment_rounds as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        -- round code like "STEM-2627-G6-BASELINE": spaces removed, upper case
        upper(nullif(regexp_replace(btrim(code::text), '\s+', '', 'g'), '')) as code,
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
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        -- set when a round is replaced by a newer one with the same code; NULL means the round is current
        case
            when btrim(deleted_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(deleted_at::text)::timestamptz
        end as deleted_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Assessment_Rounds') }}
)

select
    id,
    code,
    project_id,
    grade,
    period,
    period_label,
    academic_year,
    tenant_id,
    created_at,
    updated_at,
    deleted_at
from assessment_rounds
where id is not null
