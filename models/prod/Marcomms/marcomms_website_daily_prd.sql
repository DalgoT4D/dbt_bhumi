{{ config(
  materialized='table',
  tags=["marcomms", "prod"]
) }}

-- Website traffic for the Marcomms dashboard, one row per GA4 property per day, with FY /
-- quarter / month columns for filtering.
-- IMPORTANT - rates: the *_pct columns are for ONE day. For any longer period the dashboard
-- must divide the SUMS - sum(volunteer_page_sessions) / sum(total_sessions) - never average
-- the daily percentages, which would weight a quiet Sunday the same as a campaign day.
-- marcomms_kpi_scorecard_prd already does this per month, quarter and FY.
-- IMPORTANT - is_partial_day: the newest day is usually synced before it ends, so its counts
-- are low; filter is_partial_day = false on trend charts. The daily *_pct columns are NULL on
-- such a day, because its reports may cover different hours.
-- definitions (organic = Organic Search; the volunteer and donate pages, old site and new)
-- are documented in marcomms_website_daily_int.

with website as (
    select * from {{ ref('marcomms_website_daily_int') }}
),

calendar as (
    select * from {{ ref('marcomms_calendar_int') }}
)

select
    w.report_date,
    c.fy_label,
    c.fy_start_year,
    c.fy_quarter,
    c.fy_quarter_label,
    c.month_start_date,
    c.month_label,
    c.fy_month_no,
    c.week_start_date,
    w.property_id,
    w.total_sessions,
    w.organic_search_sessions,
    w.organic_all_sessions,
    w.organic_social_sessions,
    w.direct_sessions,
    w.referral_sessions,
    w.email_sessions,
    w.ai_assistant_sessions,
    w.paid_and_other_sessions,
    w.unassigned_sessions,
    w.volunteer_page_sessions,
    w.donate_page_sessions,
    w.engaged_sessions,
    w.total_users,
    w.new_users,
    w.page_views,
    w.bounce_rate,
    w.avg_session_duration_sec,
    case
        when not w.is_partial_day
            then round(100.0 * w.organic_search_sessions / nullif(w.total_sessions, 0), 2)
    end as organic_search_share_pct,
    case
        when not w.is_partial_day
            then round(100.0 * w.volunteer_page_sessions / nullif(w.total_sessions, 0), 2)
    end as volunteer_conversion_pct,
    case
        when not w.is_partial_day
            then round(100.0 * w.donate_page_sessions / nullif(w.total_sessions, 0), 2)
    end as donation_conversion_pct,
    w.is_partial_day,
    w.has_overview_report,
    w.has_channel_report,
    w.has_page_report
from website as w
left join calendar as c on w.report_date = c.calendar_date
