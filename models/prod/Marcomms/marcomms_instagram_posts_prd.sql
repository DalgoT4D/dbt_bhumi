{{ config(
  materialized='table',
  tags=["marcomms", "prod"]
) }}

-- Instagram posts for the Marcomms dashboard, one row per post, with FY / quarter / month
-- columns on the IST posting date.
-- posts in a period = count of rows. Series KPIs: filter is_humans_of_bhumi for "Humans of
-- Bhumi", is_impact_story for "Impact Stories Published" (#StoriesOfChange). The rules behind
-- both flags sit at the top of marcomms_ig_posts_int.
-- IMPORTANT - reach and engagement_rate_pct are NULL for posts more than ~2 years old (Meta
-- discards older impression data), so compare reach only across periods within the last two
-- years; filter is_reach_reliable when averaging. likes and comments are complete for all posts.
-- hashtags (space-separated, lower case) and caption support keyword search in the dashboard.

with posts as (
    select * from {{ ref('marcomms_ig_posts_int') }}
),

calendar as (
    select * from {{ ref('marcomms_calendar_int') }}
)

select
    p.media_id,
    p.posted_date,
    p.posted_at,
    c.fy_label,
    c.fy_start_year,
    c.fy_quarter,
    c.fy_quarter_label,
    c.month_start_date,
    c.month_label,
    c.fy_month_no,
    c.week_start_date,
    p.username,
    p.content_format,
    p.content_series,
    p.is_humans_of_bhumi,
    p.is_impact_story,
    p.post_title,
    p.hashtags,
    p.caption,
    p.permalink,
    p.reach,
    p.likes,
    p.comments,
    p.saves,
    p.shares,
    p.follows,
    p.profile_visits,
    p.total_engagements,
    p.engagement_rate_pct,
    p.reels_avg_watch_time_sec,
    p.reels_total_watch_time_sec,
    p.is_reach_reliable,
    p.reach_as_reported,
    p.has_insights
from posts as p
left join calendar as c on p.posted_date = c.calendar_date
