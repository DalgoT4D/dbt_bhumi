{{ config(
  materialized='table',
  tags=["marcomms", "staging"]
) }}

-- GA4 website overview, one row per GA4 property per day (property 465709354, data from
-- 2026-06-29, the connector's start date).
-- source_if_exists keeps the model building (with zero rows and a warning) if the stream table
-- is ever dropped or renamed, so one broken stream does not stop the whole pipeline.
-- the connector may deliver the date dimension as YYYYMMDD or YYYY-MM-DD; both are handled.
-- de-duplicated to the latest extract per property per day, in case the connection is ever
-- switched to an append mode with a lookback window.
-- IMPORTANT - is_partial_day: the newest day is usually synced before it has ended (the
-- 2026-12-26 row was extracted at 16:08 IST and shows a third of a normal day). A day counts
-- as partial when it was extracted on or before the day itself, in IST - the property's
-- reporting time zone. The next sync replaces the row with the full day.

with source as (
    {{ source_if_exists('marcomms_ga4', 'website_overview', {
        '_airbyte_extracted_at': 'timestamptz',
        'property_id': 'varchar',
        'date': 'varchar',
        'sessions': 'bigint',
        'totalUsers': 'bigint',
        'newUsers': 'bigint',
        'screenPageViews': 'bigint',
        'bounceRate': 'numeric',
        'averageSessionDuration': 'numeric',
        'sessionsPerUser': 'numeric',
        'screenPageViewsPerSession': 'numeric'
    }) }}
),

cleaned as (
    select
        nullif(btrim(property_id::text), '') as property_id,
        case
            when btrim(date::text) ~ '^\d{8}$' then to_date(btrim(date::text), 'YYYYMMDD')
            when btrim(date::text) ~ '^\d{4}-\d{2}-\d{2}$' then btrim(date::text)::date
        end as report_date,
        sessions::bigint as sessions,
        "totalUsers"::bigint as total_users,
        "newUsers"::bigint as new_users,
        "screenPageViews"::bigint as page_views,
        "bounceRate"::numeric as bounce_rate,
        "averageSessionDuration"::numeric as avg_session_duration_sec,
        "sessionsPerUser"::numeric as sessions_per_user,
        "screenPageViewsPerSession"::numeric as page_views_per_session,
        _airbyte_extracted_at as extracted_at
    from source
),

deduped as (
    select
        *,
        row_number() over (
            partition by property_id, report_date
            order by extracted_at desc
        ) as row_rank
    from cleaned
    where report_date is not null
)

select
    property_id,
    report_date,
    sessions,
    total_users,
    new_users,
    page_views,
    bounce_rate,
    avg_session_duration_sec,
    sessions_per_user,
    page_views_per_session,
    report_date >= (extracted_at at time zone 'Asia/Kolkata')::date as is_partial_day,
    extracted_at
from deduped
where row_rank = 1
