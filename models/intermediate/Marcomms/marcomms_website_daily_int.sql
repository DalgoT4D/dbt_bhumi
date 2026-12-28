{{ config(
  materialized='table',
  tags=["marcomms", "int"]
) }}

-- Website traffic, one row per GA4 property per day, joining the three GA4 reports: the
-- overview (totals), the channel report (pivoted to one column per channel family) and the
-- page report (pivoted to the volunteer and donation page groups).
--
-- KPI definitions used downstream:
--   total visits     = GA4 sessions from the overview report (falls back to the sum of the
--                      channel report on a day the overview is missing)
--   organic visits   = sessions in channel 'Organic Search', GA4's standard meaning of
--                      "organic". organic_all_sessions adds every other 'Organic ...' channel
--                      (Social / Video / Shopping). AI Assistant (ChatGPT, Gemini, Perplexity
--                      referrals) is its own GA4 channel and its own column, not organic.
--   volunteer / donation page sessions = sessions that viewed a page in page_rules below.
--                      These are "visits that reached the page", not landing-page entries;
--                      the source report has no landingPage dimension.
-- the channel columns are disjoint and add up to the channel total: organic_all + direct +
-- referral + email + ai_assistant + unassigned + paid_and_other (every remaining channel).
--
-- page_rules: edit here when the site's URLs change. Paths are matched EXACTLY after
-- normalisation (lower case, no query string, no trailing slash). The site was relaunched on
-- 2026-11-17, so each group lists the old and the new page:
--   volunteer  /volunteer (old site), /join/volunteer and /join-us/volunteer (new site)
--   donate     /donation and /bhumi-donate (old site), /donate and /bs-donate (new site)
-- exact matching matters: crawlers generate thousands of fake sub-paths such as
-- /join-us/volunteer/kolkata/about-us/join/..., which a prefix rule would count. Real
-- sub-pages (/join/volunteer/<city>) get a handful of sessions and are left out too.
-- the hero "Donate Now" button goes to give.bhumi.ngo, a separate host; its visits only
-- appear here if that site carries the same GA4 tag, in which case its paths need a rule.
-- a session that viewed two pages in the same group is counted twice (the report is
-- sessions per page); this only matters around the relaunch, when both pages were live.
-- a channel or page column is 0 only when that report exists for the day and simply had no
-- matching sessions; it is NULL when the report itself is missing for the day, so a gap in
-- one report never reads as a 0% conversion.
-- is_partial_day: true when any report present for the day was synced before the day ended
-- (see marcomms_ga4_website_overview_stg). Reports can be synced at different times, so on
-- such a day the conversion numerator and denominator may cover different hours.

with overview as (
    select * from {{ ref('marcomms_ga4_website_overview_stg') }}
),

channels as (
    select
        property_id,
        report_date,
        sum(sessions) as channel_report_sessions,
        sum(sessions) filter (where channel_group = 'Organic Search') as organic_search_sessions,
        sum(sessions) filter (
            where channel_group in ('Organic Search', 'Organic Social', 'Organic Video', 'Organic Shopping')
        ) as organic_all_sessions,
        sum(sessions) filter (where channel_group = 'Organic Social') as organic_social_sessions,
        sum(sessions) filter (where channel_group = 'Direct') as direct_sessions,
        sum(sessions) filter (where channel_group = 'Referral') as referral_sessions,
        sum(sessions) filter (where channel_group = 'Email') as email_sessions,
        sum(sessions) filter (where channel_group = 'AI Assistant') as ai_assistant_sessions,
        sum(sessions) filter (
            where channel_group not in (
                'Organic Search', 'Organic Social', 'Organic Video', 'Organic Shopping',
                'Direct', 'Referral', 'Email', 'AI Assistant', 'Unassigned'
            )
        ) as paid_and_other_sessions,
        sum(sessions) filter (where channel_group = 'Unassigned') as unassigned_sessions,
        sum(engaged_sessions) as engaged_sessions,
        bool_or(is_partial_day) as is_partial_day
    from {{ ref('marcomms_ga4_traffic_channels_stg') }}
    group by property_id, report_date
),

page_rules as (
    select
        page_group,
        path_pattern
    from (
        -- LT02 is off for VALUES lists only: CI's sqlfluff (4.1, the last for Python 3.9) and
        -- newer releases demand opposite indentation for the tuples, so no layout passes both.
        -- noqa: disable=LT02
        values
            ('volunteer', '^/(volunteer|join/volunteer|join-us/volunteer)$'),
            ('donate', '^/(donation|bhumi-donate|donate|bs-donate)$')
    ) as rules (page_group, path_pattern)
    -- noqa: enable=LT02
),

pages as (
    select
        p.property_id,
        p.report_date,
        sum(p.sessions) filter (where r.page_group = 'volunteer') as volunteer_page_sessions,
        sum(p.sessions) filter (where r.page_group = 'donate') as donate_page_sessions,
        bool_or(p.is_partial_day) as is_partial_day
    from {{ ref('marcomms_ga4_page_sessions_stg') }} as p
    left join page_rules as r on p.page_path ~ r.path_pattern
    group by p.property_id, p.report_date
),

day_keys as (
    select
        property_id,
        report_date
    from overview
    union
    select
        property_id,
        report_date
    from channels
    union
    select
        property_id,
        report_date
    from pages
)

select
    k.property_id,
    k.report_date,
    coalesce(o.sessions, c.channel_report_sessions) as total_sessions,
    o.total_users,
    o.new_users,
    o.page_views,
    o.bounce_rate,
    o.avg_session_duration_sec,
    c.engaged_sessions,
    case when c.report_date is not null then coalesce(c.organic_search_sessions, 0) end as organic_search_sessions,
    case when c.report_date is not null then coalesce(c.organic_all_sessions, 0) end as organic_all_sessions,
    case when c.report_date is not null then coalesce(c.organic_social_sessions, 0) end as organic_social_sessions,
    case when c.report_date is not null then coalesce(c.direct_sessions, 0) end as direct_sessions,
    case when c.report_date is not null then coalesce(c.referral_sessions, 0) end as referral_sessions,
    case when c.report_date is not null then coalesce(c.email_sessions, 0) end as email_sessions,
    case when c.report_date is not null then coalesce(c.ai_assistant_sessions, 0) end as ai_assistant_sessions,
    case when c.report_date is not null then coalesce(c.paid_and_other_sessions, 0) end as paid_and_other_sessions,
    case when c.report_date is not null then coalesce(c.unassigned_sessions, 0) end as unassigned_sessions,
    case when pg.report_date is not null then coalesce(pg.volunteer_page_sessions, 0) end as volunteer_page_sessions,
    case when pg.report_date is not null then coalesce(pg.donate_page_sessions, 0) end as donate_page_sessions,
    o.report_date is not null as has_overview_report,
    c.report_date is not null as has_channel_report,
    pg.report_date is not null as has_page_report,
    coalesce(o.is_partial_day, false)
    or coalesce(c.is_partial_day, false)
    or coalesce(pg.is_partial_day, false) as is_partial_day
from day_keys as k
left join overview as o
    on k.property_id is not distinct from o.property_id and k.report_date = o.report_date
left join channels as c
    on k.property_id is not distinct from c.property_id and k.report_date = c.report_date
left join pages as pg
    on k.property_id is not distinct from pg.property_id and k.report_date = pg.report_date
