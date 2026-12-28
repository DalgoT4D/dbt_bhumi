{{ config(
  materialized='table',
  tags=["marcomms", "staging"]
) }}

-- GA4 traffic by channel, one row per GA4 property per day per session default channel
-- grouping (Organic Search, Direct, Referral, Organic Social, AI Assistant, Email, ...).
-- source stream: traffic_acquisition_session_default_channel_grouping_report.
-- channel names are kept exactly as GA4 emits them, because downstream models match on the
-- literal 'Organic Search' etc. A null grouping becomes 'Unassigned', which is GA4's own label.
-- the channel totals match the overview report to within a session or two a day (GA4
-- estimates distinct counts), so the overview stays the source of the total-visits KPI.
-- is_partial_day: see marcomms_ga4_website_overview_stg.

with source as (
    {{ source_if_exists('marcomms_ga4', 'traffic_channels', {
        '_airbyte_extracted_at': 'timestamptz',
        'property_id': 'varchar',
        'date': 'varchar',
        'sessionDefaultChannelGrouping': 'varchar',
        'sessions': 'bigint',
        'engagedSessions': 'bigint',
        'totalUsers': 'bigint',
        'engagementRate': 'numeric',
        'eventCount': 'bigint',
        'eventsPerSession': 'numeric',
        'userEngagementDuration': 'numeric',
        'totalRevenue': 'numeric'
    }) }}
),

cleaned as (
    select
        nullif(btrim(property_id::text), '') as property_id,
        case
            when btrim(date::text) ~ '^\d{8}$' then to_date(btrim(date::text), 'YYYYMMDD')
            when btrim(date::text) ~ '^\d{4}-\d{2}-\d{2}$' then btrim(date::text)::date
        end as report_date,
        coalesce(nullif(btrim("sessionDefaultChannelGrouping"::text), ''), 'Unassigned') as channel_group,
        sessions::bigint as sessions,
        "engagedSessions"::bigint as engaged_sessions,
        "totalUsers"::bigint as total_users,
        "engagementRate"::numeric as engagement_rate,
        "eventCount"::bigint as event_count,
        "eventsPerSession"::numeric as events_per_session,
        "userEngagementDuration"::numeric as user_engagement_duration_sec,
        "totalRevenue"::numeric as total_revenue,
        _airbyte_extracted_at as extracted_at
    from source
),

deduped as (
    select
        *,
        row_number() over (
            partition by property_id, report_date, channel_group
            order by extracted_at desc
        ) as row_rank
    from cleaned
    where report_date is not null
)

select
    property_id,
    report_date,
    channel_group,
    sessions,
    engaged_sessions,
    total_users,
    engagement_rate,
    event_count,
    events_per_session,
    user_engagement_duration_sec,
    total_revenue,
    report_date >= (extracted_at at time zone 'Asia/Kolkata')::date as is_partial_day,
    extracted_at
from deduped
where row_rank = 1
