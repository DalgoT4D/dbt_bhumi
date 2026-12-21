{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with subjects as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        -- machine key like "reading_comprehension" or "_holder": lower case, spaces become "_"
        lower(nullif(regexp_replace(btrim(key::text), '\s+', '_', 'g'), '')) as key,
        -- display name kept as typed ("STEM", "Fellowship FLN", "Eco-champs"), double spaces collapsed
        nullif(regexp_replace(btrim(name::text), '\s+', ' ', 'g'), '') as name,
        -- the parent subject (e.g. "STEM" for "Maths"); NULL for top-level subjects
        lower(nullif(btrim(parent_id::text), '')) as parent_id,
        lower(nullif(btrim(project_id::text), '')) as project_id,
        case
            when btrim(display_order::text) ~ '^-?\d+$' then btrim(display_order::text)::integer
        end as display_order,
        -- TRUE / FALSE flags; also accepts t/f, 1/0, yes/no, anything else becomes NULL
        case
            when lower(btrim(is_active::text)) in ('true', 't', '1', 'yes', 'y') then true
            when lower(btrim(is_active::text)) in ('false', 'f', '0', 'no', 'n') then false
        end as is_active,
        case
            when lower(btrim(is_holder::text)) in ('true', 't', '1', 'yes', 'y') then true
            when lower(btrim(is_holder::text)) in ('false', 'f', '0', 'no', 'n') then false
        end as is_holder,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Subjects') }}
)

select
    id,
    key,
    name,
    parent_id,
    project_id,
    display_order,
    is_active,
    is_holder,
    tenant_id,
    created_at,
    updated_at
from subjects
where id is not null
