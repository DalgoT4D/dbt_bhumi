{{ config(
  materialized='table',
  tags=["marcomms", "prod"]
) }}

-- Website traffic by acquisition channel, one row per GA4 property per day per channel, for
-- channel-mix charts (pie / stacked bar) on the Marcomms dashboard.
-- channel_group is GA4's session default channel grouping as emitted; channel_family folds
-- it into the few buckets leadership reads: Organic Search, Organic Social (with Organic
-- Video / Shopping), Direct, Referral, AI Assistant, Email, Paid & other, Unassigned.
-- is_organic_search marks the channel behind the "Website Organic Visits" KPI.
-- is_partial_day: the newest day is usually synced before it ends; filter it out of trends.
-- single upstream with no re-grain, so this reads staging directly.

with channels as (
    select * from {{ ref('marcomms_ga4_traffic_channels_stg') }}
),

calendar as (
    select * from {{ ref('marcomms_calendar_int') }}
)

select
    ch.report_date,
    c.fy_label,
    c.fy_start_year,
    c.fy_quarter,
    c.fy_quarter_label,
    c.month_start_date,
    c.month_label,
    c.fy_month_no,
    c.week_start_date,
    ch.property_id,
    ch.channel_group,
    case
        when ch.channel_group = 'Organic Search' then 'Organic Search'
        when ch.channel_group in ('Organic Social', 'Organic Video', 'Organic Shopping') then 'Organic Social'
        when ch.channel_group = 'Direct' then 'Direct'
        when ch.channel_group = 'Referral' then 'Referral'
        when ch.channel_group = 'AI Assistant' then 'AI Assistant'
        when ch.channel_group = 'Email' then 'Email'
        when ch.channel_group = 'Unassigned' then 'Unassigned'
        else 'Paid & other'
    end as channel_family,
    ch.channel_group = 'Organic Search' as is_organic_search,
    ch.sessions,
    ch.engaged_sessions,
    ch.total_users,
    ch.engagement_rate,
    ch.event_count,
    ch.user_engagement_duration_sec,
    ch.total_revenue,
    ch.is_partial_day
from channels as ch
left join calendar as c on ch.report_date = c.calendar_date
