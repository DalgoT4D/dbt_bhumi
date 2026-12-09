{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with schools as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        -- collapses double spaces and fixes comma spacing ("School ,Semmancheri" -> "School, Semmancheri")
        nullif(btrim(regexp_replace(regexp_replace(name::text, '\s+', ' ', 'g'), '\s*,\s*', ', ', 'g')), '') as name,
        lower(nullif(btrim(status::text), '')) as status,
        -- title-cases city so "pune", "PUNE" and "Pune" group together
        initcap(nullif(regexp_replace(btrim(city::text), '\s+', ' ', 'g'), '')) as city,
        -- keys are lowercase slugs ("tamil_nadu", "chengalpattu")
        lower(nullif(btrim(district_key::text), '')) as district_key,
        lower(nullif(btrim(state_key::text), '')) as state_key,
        -- JSON list "[6, 7, 8]" -> integer array {6,7,8}
        case
            when btrim(grades_covered::text) ~ '^\[[\d,\s]*\]$' then translate(btrim(grades_covered::text), '[]', '{}')::integer[]
        end as grades_covered,
        -- JSON object of grade -> divisions ({"6": ["A", "B"]})
        case
            when btrim(divisions_per_grade::text) ~ '^\{' then btrim(divisions_per_grade::text)::jsonb
        end as divisions_per_grade,
        lower(nullif(btrim(donor_id::text), '')) as donor_id,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Schools') }}
)

select
    id,
    name,
    status,
    city,
    district_key,
    state_key,
    grades_covered,
    divisions_per_grade,
    donor_id,
    tenant_id,
    created_at,
    updated_at
from schools
where
    id is not null
    and name is not null
