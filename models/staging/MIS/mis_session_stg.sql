{{ config(
  materialized='table',
  tags=["mis", "staging"]
) }}

-- trims every value and turns empty cells into NULL
with sessions as (
    select
        lower(nullif(btrim(id::text), '')) as id,
        lower(nullif(btrim(status::text), '')) as status,
        lower(nullif(btrim(project_id::text), '')) as project_id,
        lower(nullif(btrim(topic_id::text), '')) as topic_id,
        lower(nullif(btrim(school_id::text), '')) as school_id,
        lower(nullif(btrim(trainer_id::text), '')) as trainer_id,
        -- JSON list "[6, 7, 8]" -> integer array {6,7,8}
        case
            when btrim(planned_grades::text) ~ '^\[[\d,\s]*\]$' then translate(btrim(planned_grades::text), '[]', '{}')::integer[]
        end as planned_grades,
        -- JSON object of grade -> divisions ({"8": ["A2"]})
        case
            when btrim(planned_divisions::text) ~ '^\{' then btrim(planned_divisions::text)::jsonb
        end as planned_divisions,
        -- only casts values that start with a YYYY-MM-DD date, anything else becomes NULL
        case
            when btrim(scheduled_date::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(scheduled_date::text)::date
        end as scheduled_date,
        -- only casts values that look like a clock time (HH:MM, HH:MM:SS, 10:00 AM), anything else becomes NULL
        case
            when btrim(scheduled_start_time::text) ~ '^\d{1,2}:\d{2}' then btrim(scheduled_start_time::text)::time
        end as scheduled_start_time,
        case
            when btrim(scheduled_end_time::text) ~ '^\d{1,2}:\d{2}' then btrim(scheduled_end_time::text)::time
        end as scheduled_end_time,
        case
            when btrim(scheduled_start_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(scheduled_start_at::text)::timestamptz
        end as scheduled_start_at,
        case
            when btrim(scheduled_end_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(scheduled_end_at::text)::timestamptz
        end as scheduled_end_at,
        lower(nullif(btrim(tenant_id::text), '')) as tenant_id,
        case
            when btrim(created_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(created_at::text)::timestamptz
        end as created_at,
        case
            when btrim(updated_at::text) ~ '^\d{4}-\d{2}-\d{2}' then btrim(updated_at::text)::timestamptz
        end as updated_at,
        _airbyte_extracted_at
    from {{ source('mis_raw_data', 'Sessions') }}
)

select
    id,
    status,
    project_id,
    topic_id,
    school_id,
    trainer_id,
    planned_grades,
    planned_divisions,
    scheduled_date,
    scheduled_start_time,
    scheduled_end_time,
    scheduled_start_at,
    scheduled_end_at,
    tenant_id,
    created_at,
    updated_at
from sessions
where
    id is not null
