{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with trainers as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        lower(nullif(btrim(user_id::text), '')) as user_id,
        -- collapses double spaces inside names ("Priya  Sharma" -> "Priya Sharma")
        nullif(regexp_replace(btrim(full_name::text), '\s+', ' ', 'g'), '') as full_name,
        lower(nullif(btrim(status::text), '')) as status,
        case
            when btrim(tcm_level_on_onboarding::text) ~ '^\d+$' then btrim(tcm_level_on_onboarding::text)::integer
        end as tcm_level_on_onboarding,
        lower(nullif(btrim(current_pm_id::text), '')) as current_pm_id,
        -- keys are lowercase slugs ("tamil_nadu", "krishnagiri")
        lower(nullif(btrim(district_key::text), '')) as district_key,
        lower(nullif(btrim(state_key::text), '')) as state_key,
        -- hashes are only trimmed, never re-cased, so they still match the hashing system
        nullif(btrim(email_hashed::text), '') as email_hashed,
        nullif(btrim(phone_hashed::text), '') as phone_hashed,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Trainers') }}
)

select
    id,
    user_id,
    full_name,
    status,
    tcm_level_on_onboarding,
    current_pm_id,
    district_key,
    state_key,
    email_hashed,
    phone_hashed,
    tenant_id,
    created_at,
    updated_at
from trainers
where
    id is not null
    and full_name is not null
