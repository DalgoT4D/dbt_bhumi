{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with projects as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        -- collapses double spaces inside names ("Life  Skills" -> "Life Skills")
        nullif(regexp_replace(btrim(name::text), '\s+', ' ', 'g'), '') as name,
        lower(nullif(btrim(status::text), '')) as status,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Projects') }}
)

select
    id,
    name,
    status,
    tenant_id
from projects
where
    id is not null
    and name is not null
