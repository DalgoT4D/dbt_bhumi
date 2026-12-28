{{ config(
  materialized='table',
  tags=["marcomms", "prod"]
) }}

{#- The Instagram follower KPIs follow the main Bhumi account only, so connecting
    @humans.bhumi later does not silently fold its followers into the headline numbers. -#}
{%- set main_instagram_account = 'bhumiorg' -%}

-- Marcomms KPI scorecard (leadership view), one row per KPI per started Month, FY Quarter and
-- Financial Year from FY 2019-20, with the previous period, same period last year and a
-- data_status saying how far the value can be trusted.
-- KPIs: the 8 in the platform team KPI sheet (is_core_kpi) plus 4 supporting measures;
-- kpi_definition says exactly what is counted. Aggregation:
--   sum    flows (visits, new followers, stories) - the period total
--   ratio  conversions - sum(numerator) / sum(denominator) * 100 over the period, never an
--          average of daily rates; unit 'percent', so changes are percentage points
--   last   follower totals - the last snapshot inside the period
--
-- IMPORTANT - NULL is not zero. actual_value is NULL when the KPI's source has no data for any
-- part of the period (data_status 'No data for period' or 'Source not connected'). Inside the
-- covered range a count KPI with no events IS a real 0. Coverage per KPI:
--   website KPIs       complete days GA4 delivered (from 2026-06-29; partial days skipped)
--   follower KPIs      days a figure exists (history only accumulates from Nov / Dec 2026);
--                      LinkedIn growth needs two snapshots, so it starts the day after the first
--   post / story / enquiry counts  first record in the source up to its latest sync date
-- data_status (meanings in schema.yml): Source not connected, Collecting history (connected
-- but too few days for a first value), No data for period, Period in progress, Complete,
-- Partial data. previous_period_status / same_period_last_year_status flag a change computed
-- against a period that was not 'Complete' (e.g. GA4 Q1 FY 2026-27 holds only 29-30 Jun).
-- targets are not modelled yet; achieved / missed needs a target source (see schema.yml).

with as_of as (
    select (now() at time zone 'Asia/Kolkata')::date as as_of_date
),

calendar as (
    select *
    from {{ ref('marcomms_calendar_int') }}
    where calendar_date >= date '2019-04-01'
),

periods as (
    select distinct
        'Month' as period_type,
        1 as period_type_order,
        month_start_date as period_start,
        month_end_date as period_end,
        month_label as period_label,
        fy_label,
        fy_start_year,
        fy_quarter
    from calendar
    union all
    select distinct
        'Quarter' as period_type,
        2 as period_type_order,
        quarter_start_date as period_start,
        quarter_end_date as period_end,
        fy_quarter_label as period_label,
        fy_label,
        fy_start_year,
        fy_quarter
    from calendar
    union all
    select distinct
        'Financial Year' as period_type,
        3 as period_type_order,
        fy_start_date as period_start,
        fy_end_date as period_end,
        fy_label as period_label,
        -- unique alias for the linter only; a union takes the first branch's column names
        fy_label as fy_label_of_period,
        fy_start_year,
        null::text as fy_quarter
    from calendar
),

started_periods as (
    select p.*
    from periods as p
    cross join as_of as a
    where p.period_start <= a.as_of_date
),

kpis as (
    select *
    from (
        -- noqa: disable=LT02
        values
            (
                'WEB_ORGANIC_VISITS', 'Website Organic Visits', 'Website', 'Basic', true, 1, 'Website',
                'Google Analytics 4', 'sum', 'count',
                'Sessions on www.bhumi.ngo from the Organic Search channel (GA4), summed over the period.'
            ),
            (
                'WEB_TOTAL_VISITS', 'Website Total Visits', 'Website', 'Basic', true, 2, 'Website',
                'Google Analytics 4', 'sum', 'count',
                'All sessions on www.bhumi.ngo (GA4), summed over the period.'
            ),
            (
                'WEB_VOLUNTEER_CONVERSION', 'Website Conversion to Volunteer Page', 'Website', 'Derived', true, 3,
                'Website', 'Google Analytics 4', 'ratio', 'percent',
                'Sessions that viewed the volunteer page (/join/volunteer; /volunteer before the 17 Nov 2026 relaunch) as a % of all website sessions in the period (GA4).'
            ),
            (
                'WEB_DONATION_CONVERSION', 'Website Conversion to Donation Page', 'Website', 'Derived', true, 4,
                'Website', 'Google Analytics 4', 'ratio', 'percent',
                'Sessions that viewed the donation page (/donate; /donation before the 17 Nov 2026 relaunch) as a % of all website sessions in the period (GA4). give.bhumi.ngo is not counted.'
            ),
            (
                'IG_FOLLOWER_GROWTH', 'Instagram Follower Growth', 'Social growth', 'Basic', true, 5, 'Instagram',
                'Instagram Insights', 'sum', 'count',
                'New followers of @bhumiorg in the period as reported daily by Instagram (gross new follows; unfollows are not subtracted).'
            ),
            (
                'LI_FOLLOWER_GROWTH', 'LinkedIn Follower Growth', 'Social growth', 'Basic', true, 6, 'LinkedIn',
                'LinkedIn Page analytics', 'sum', 'count',
                'Net change in Bhumi LinkedIn page followers over the period, from daily follower-total snapshots (new follows minus unfollows).'
            ),
            (
                'IMPACT_STORIES_PUBLISHED', 'Impact Stories Published', 'Content', 'Basic', true, 7, 'Instagram',
                'Instagram posts', 'sum', 'count',
                'Instagram posts tagged #StoriesOfChange in the period. LinkedIn posts are not synced, and the story sheet does not record what was posted.'
            ),
            (
                'HUMANS_OF_BHUMI', 'Humans of Bhumi', 'Content', 'Basic', true, 8, 'Instagram',
                'Instagram posts', 'sum', 'count',
                'Humans of Bhumi posts in the period: @bhumiorg posts with #HumansOfBhumi or "Humans of Bhumi" in the caption. The @humans.bhumi account is not yet connected.'
            ),
            (
                'IMPACT_STORIES_SUBMITTED', 'Impact Stories Submitted', 'Content', 'Supporting', false, 9,
                'Story form', 'Impact story form (Google Sheet)', 'sum', 'count',
                'Stories submitted through the impact story form in the period, excluding repeat submissions of the same story.'
            ),
            (
                'IG_TOTAL_FOLLOWERS', 'Instagram Total Followers', 'Social growth', 'Supporting', false, 10,
                'Instagram', 'Instagram account', 'last', 'count',
                '@bhumiorg follower total on the last snapshot day in the period.'
            ),
            (
                'LI_TOTAL_FOLLOWERS', 'LinkedIn Total Followers', 'Social growth', 'Supporting', false, 11,
                'LinkedIn', 'LinkedIn Page', 'last', 'count',
                'Bhumi LinkedIn page follower total on the last snapshot day in the period.'
            ),
            (
                'CSR_ENQUIRIES', 'Website Partnership / CSR Enquiries', 'Leads', 'Supporting', false, 12,
                'Website', 'Website contact form (Google Sheet)', 'sum', 'count',
                'Enquiries submitted through the website partnership / CSR contact form in the period (test entries excluded).'
            )
        -- noqa: enable=LT02 (VALUES indentation: see marcomms_website_daily_int)
    ) as k (
        kpi_id, kpi_name, kpi_category, kpi_type, is_core_kpi, display_order, platform,
        data_source, aggregation, unit, kpi_definition
    )
),

website as (
    select * from {{ ref('marcomms_website_daily_int') }}
    where not is_partial_day
),

followers as (
    select * from {{ ref('marcomms_social_followers_daily_int') }}
    where
        platform = 'LinkedIn'
        or (platform = 'Instagram' and account_name = '{{ main_instagram_account }}')
),

posts as (
    select * from {{ ref('marcomms_ig_posts_int') }}
),

-- one row per KPI per day that contributes to it. snapshot_value is used only by 'last' KPIs.
daily_facts as (
    select
        'WEB_ORGANIC_VISITS' as kpi_id,
        report_date as metric_date,
        organic_search_sessions::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from website
    where organic_search_sessions is not null
    union all
    select
        'WEB_TOTAL_VISITS' as kpi_id,
        report_date as metric_date,
        total_sessions::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from website
    where total_sessions is not null
    union all
    select
        'WEB_VOLUNTEER_CONVERSION' as kpi_id,
        report_date as metric_date,
        volunteer_page_sessions::numeric as numerator,
        total_sessions::numeric as denominator,
        null::numeric as snapshot_value
    from website
    where volunteer_page_sessions is not null and total_sessions is not null
    union all
    select
        'WEB_DONATION_CONVERSION' as kpi_id,
        report_date as metric_date,
        donate_page_sessions::numeric as numerator,
        total_sessions::numeric as denominator,
        null::numeric as snapshot_value
    from website
    where donate_page_sessions is not null and total_sessions is not null
    union all
    select
        'IG_FOLLOWER_GROWTH' as kpi_id,
        metric_date,
        new_followers::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from followers
    where platform = 'Instagram' and new_followers is not null
    union all
    select
        'LI_FOLLOWER_GROWTH' as kpi_id,
        metric_date,
        net_follower_change::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from followers
    where platform = 'LinkedIn' and net_follower_change is not null
    union all
    select
        'IG_TOTAL_FOLLOWERS' as kpi_id,
        metric_date,
        null::numeric as numerator,
        null::numeric as denominator,
        total_followers::numeric as snapshot_value
    from followers
    where platform = 'Instagram' and total_followers is not null
    union all
    select
        'LI_TOTAL_FOLLOWERS' as kpi_id,
        metric_date,
        null::numeric as numerator,
        null::numeric as denominator,
        total_followers::numeric as snapshot_value
    from followers
    where platform = 'LinkedIn' and total_followers is not null
    union all
    select
        'IMPACT_STORIES_PUBLISHED' as kpi_id,
        posted_date as metric_date,
        1::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from posts
    where is_impact_story
    union all
    select
        'HUMANS_OF_BHUMI' as kpi_id,
        posted_date as metric_date,
        1::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from posts
    where is_humans_of_bhumi
    union all
    select
        'IMPACT_STORIES_SUBMITTED' as kpi_id,
        submitted_date as metric_date,
        1::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from {{ ref('marcomms_impact_stories_stg') }}
    where not is_duplicate_submission and submitted_date is not null
    union all
    select
        'CSR_ENQUIRIES' as kpi_id,
        submitted_date as metric_date,
        1::numeric as numerator,
        null::numeric as denominator,
        null::numeric as snapshot_value
    from {{ ref('marcomms_csr_enquiries_stg') }}
    where not is_test and submitted_date is not null
),

-- the date range over which a KPI's source can be trusted to be complete. Measured KPIs are
-- covered only on days that actually carry a figure; event counts are covered from the
-- source's first record to its latest sync, so a day without events counts as a real 0.
coverage as (
    select
        kpi_id,
        min(metric_date) as coverage_start,
        max(metric_date) as coverage_end
    from daily_facts
    where
        kpi_id in (
            'WEB_ORGANIC_VISITS', 'WEB_TOTAL_VISITS', 'WEB_VOLUNTEER_CONVERSION', 'WEB_DONATION_CONVERSION',
            'IG_FOLLOWER_GROWTH', 'IG_TOTAL_FOLLOWERS', 'LI_TOTAL_FOLLOWERS'
        )
    group by kpi_id
    union all
    -- a net change needs a previous snapshot, so growth is covered from the day after the first
    -- snapshot. With a single snapshot the range is empty (start after end): 'Collecting history'.
    select
        'LI_FOLLOWER_GROWTH' as kpi_id,
        min(metric_date) + 1 as coverage_start,
        max(metric_date) as coverage_end
    from followers
    where platform = 'LinkedIn' and total_followers is not null
    having count(*) > 0
    union all
    select
        k.kpi_id,
        min(m.posted_date) as coverage_start,
        max((m.extracted_at at time zone 'Asia/Kolkata')::date) as coverage_end
    from {{ ref('marcomms_ig_media_stg') }} as m
    cross join (values ('IMPACT_STORIES_PUBLISHED'), ('HUMANS_OF_BHUMI')) as k (kpi_id)
    group by k.kpi_id
    union all
    select
        'IMPACT_STORIES_SUBMITTED' as kpi_id,
        min(submitted_date) as coverage_start,
        max((extracted_at at time zone 'Asia/Kolkata')::date) as coverage_end
    from {{ ref('marcomms_impact_stories_stg') }}
    union all
    select
        'CSR_ENQUIRIES' as kpi_id,
        min(submitted_date) as coverage_start,
        max((extracted_at at time zone 'Asia/Kolkata')::date) as coverage_end
    from {{ ref('marcomms_csr_enquiries_stg') }}
    where not is_test
),

period_aggregates as (
    select
        f.kpi_id,
        p.period_type,
        p.period_start,
        sum(f.numerator) as numerator,
        sum(f.denominator) as denominator,
        count(distinct f.metric_date) as days_with_data
    from daily_facts as f
    inner join started_periods as p
        on f.metric_date between p.period_start and p.period_end
    group by f.kpi_id, p.period_type, p.period_start
),

period_snapshots as (
    select distinct on (f.kpi_id, p.period_type, p.period_start)
        f.kpi_id,
        p.period_type,
        p.period_start,
        f.snapshot_value,
        f.metric_date as snapshot_date
    from daily_facts as f
    inner join started_periods as p
        on f.metric_date between p.period_start and p.period_end
    where f.snapshot_value is not null
    order by f.kpi_id asc, p.period_type asc, p.period_start asc, f.metric_date desc
),

scored as (
    select
        k.*,
        p.period_type,
        p.period_type_order,
        p.period_start,
        p.period_end,
        p.period_label,
        p.fy_label,
        p.fy_start_year,
        p.fy_quarter,
        a.as_of_date,
        cov.coverage_start,
        cov.coverage_end,
        p.period_end - p.period_start + 1 as days_in_period,
        -- least() / greatest() skip NULLs: only compute the overlap for a real, overlapping range
        case
            when
                cov.coverage_start <= cov.coverage_end
                and cov.coverage_start <= p.period_end
                and cov.coverage_end >= p.period_start
                then least(p.period_end, cov.coverage_end) - greatest(p.period_start, cov.coverage_start) + 1
            else 0
        end as days_covered,
        coalesce(
            cov.coverage_start <= cov.coverage_end
            and cov.coverage_start <= p.period_end
            and cov.coverage_end >= p.period_start,
            false
        ) as has_coverage,
        pa.numerator,
        pa.denominator,
        coalesce(pa.days_with_data, 0) as days_with_data,
        ps.snapshot_value,
        ps.snapshot_date
    from kpis as k
    cross join started_periods as p
    cross join as_of as a
    left join coverage as cov on k.kpi_id = cov.kpi_id
    left join period_aggregates as pa
        on k.kpi_id = pa.kpi_id and p.period_type = pa.period_type and p.period_start = pa.period_start
    left join period_snapshots as ps
        on k.kpi_id = ps.kpi_id and p.period_type = ps.period_type and p.period_start = ps.period_start
),

valued as (
    select
        *,
        case
            when not has_coverage then null
            when aggregation = 'sum' then coalesce(numerator, 0)
            when aggregation = 'ratio' then round(100.0 * numerator / nullif(denominator, 0), 2)
            when aggregation = 'last' then snapshot_value
        end as actual_value,
        case
            when coverage_start is null then 'Source not connected'
            when coverage_start > coverage_end then 'Collecting history'
            when not has_coverage then 'No data for period'
            when as_of_date between period_start and period_end then 'Period in progress'
            when coverage_start <= period_start and coverage_end >= period_end then 'Complete'
            else 'Partial data'
        end as data_status
    from scored
),

compared as (
    select
        v.*,
        lag(v.actual_value) over w as previous_period_value,
        lag(v.data_status) over w as previous_period_status,
        ly.actual_value as same_period_last_year_value,
        ly.data_status as same_period_last_year_status,
        coalesce(
            v.period_end = max(v.period_end) filter (where v.period_end < v.as_of_date) over (
                partition by v.kpi_id, v.period_type
            ),
            false
        ) as is_last_completed_period
    from valued as v
    left join valued as ly
        on
            v.kpi_id = ly.kpi_id
            and v.period_type = ly.period_type
            and ly.period_start = (v.period_start - interval '1 year')::date
    window w as (partition by v.kpi_id, v.period_type order by v.period_start)
)

select
    kpi_id,
    kpi_name,
    kpi_category,
    kpi_type,
    is_core_kpi,
    display_order,
    platform,
    data_source,
    unit,
    aggregation,
    kpi_definition,
    period_type,
    period_type_order,
    period_label,
    period_start,
    period_end,
    fy_label,
    fy_start_year,
    fy_quarter,
    actual_value,
    numerator,
    denominator,
    snapshot_date,
    previous_period_value,
    previous_period_status,
    actual_value - previous_period_value as change_vs_previous,
    round(100.0 * (actual_value - previous_period_value) / nullif(abs(previous_period_value), 0), 1)
        as change_pct_vs_previous,
    same_period_last_year_value,
    same_period_last_year_status,
    actual_value - same_period_last_year_value as change_vs_last_year,
    round(100.0 * (actual_value - same_period_last_year_value) / nullif(abs(same_period_last_year_value), 0), 1)
        as change_pct_vs_last_year,
    case
        when actual_value is null or previous_period_value is null then null
        when actual_value > previous_period_value then 'Up'
        when actual_value < previous_period_value then 'Down'
        else 'Flat'
    end as trend_vs_previous,
    data_status,
    days_in_period,
    days_covered,
    round(100.0 * days_covered / days_in_period, 1) as coverage_pct,
    days_with_data,
    coverage_start,
    coverage_end,
    as_of_date between period_start and period_end as is_current_period,
    is_last_completed_period,
    as_of_date
from compared
