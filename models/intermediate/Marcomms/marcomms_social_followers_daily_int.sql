{{ config(
  materialized='table',
  tags=["marcomms", "int"]
) }}

-- Social follower series, one row per platform per account per day on which ANY follower
-- figure exists. Instagram and LinkedIn are unioned into one shape so the dashboard can put
-- both platforms on one chart and filter by platform.
--
-- two different follower measures, which are NOT interchangeable:
--   new_followers        GROSS new follows that day, straight from Meta (Instagram only).
--                        Unfollows are not subtracted. NULL on days Meta has not finalised.
--   net_follower_change  change in the follower TOTAL since the previous snapshot, i.e. new
--                        follows minus unfollows. Available for both platforms, from the
--                        second snapshot onward. If a sync skips days, the whole change since
--                        the last snapshot lands on the day it resumes (see
--                        days_since_previous_snapshot).
-- the "Instagram Follower Growth" KPI uses new_followers (what Meta reports as new followers);
-- "LinkedIn Follower Growth" has to use net_follower_change, as LinkedIn's enabled streams give
-- totals only.
--
-- history coverage (see the staging models): Instagram new_followers from 2026-11-23,
-- Instagram and LinkedIn totals from 2026-12-24, all growing by one day per pipeline run.
-- Instagram insight days are Pacific-time days (Meta's reporting day) while snapshot days are
-- IST sync dates; the two are joined on the date value as-is, which is accurate to within a day.

with ig_accounts as (
    select distinct on (business_account_id)
        business_account_id,
        username
    from {{ ref('marcomms_ig_account_stg') }}
    order by business_account_id asc, snapshot_date desc
),

ig_insights as (
    select
        business_account_id,
        insight_date as metric_date,
        new_followers,
        is_follower_data_pending,
        reach,
        reach_7d,
        reach_28d
    from {{ ref('marcomms_ig_daily_insights_stg') }}
),

ig_snapshots as (
    select
        business_account_id,
        snapshot_date as metric_date,
        followers_count as total_followers
    from {{ ref('marcomms_ig_account_stg') }}
),

instagram as (
    select
        'Instagram' as platform,
        coalesce(i.business_account_id, s.business_account_id) as account_id,
        coalesce(i.metric_date, s.metric_date) as metric_date,
        s.total_followers,
        i.new_followers,
        coalesce(i.is_follower_data_pending, false) as is_follower_data_pending,
        i.reach as daily_reach,
        i.reach_7d,
        i.reach_28d
    from ig_insights as i
    full outer join ig_snapshots as s
        on i.business_account_id = s.business_account_id and i.metric_date = s.metric_date
),

linkedin as (
    select
        'LinkedIn' as platform,
        organization_urn as account_id,
        snapshot_date as metric_date,
        total_followers,
        null::bigint as new_followers,
        false as is_follower_data_pending,
        null::bigint as daily_reach,
        null::bigint as reach_7d,
        null::bigint as reach_28d
    from {{ ref('marcomms_li_followers_stg') }}
),

unioned as (
    select * from instagram
    union all
    select * from linkedin
),

li_organisations as (
    select distinct on (organization_urn)
        organization_urn,
        organization_name
    from {{ ref('marcomms_li_followers_stg') }}
    order by organization_urn asc, snapshot_date desc
),

-- net change is taken between consecutive SNAPSHOTS only, so days that carry insights but no
-- snapshot neither break the chain nor produce a change.
snapshot_changes as (
    select
        platform,
        account_id,
        metric_date,
        total_followers - lag(total_followers) over w as net_follower_change,
        metric_date - lag(metric_date) over w as days_since_previous_snapshot
    from unioned
    where total_followers is not null
    window w as (partition by platform, account_id order by metric_date)
)

select
    u.platform,
    u.account_id,
    case
        when u.platform = 'Instagram' then a.username
        else li.organization_name
    end as account_name,
    u.metric_date,
    u.total_followers,
    u.new_followers,
    u.is_follower_data_pending,
    c.net_follower_change,
    c.days_since_previous_snapshot,
    u.daily_reach,
    u.reach_7d,
    u.reach_28d
from unioned as u
left join snapshot_changes as c
    on
        u.platform = c.platform
        and u.account_id is not distinct from c.account_id
        and u.metric_date = c.metric_date
left join ig_accounts as a
    on u.platform = 'Instagram' and u.account_id = a.business_account_id
left join li_organisations as li
    on u.platform = 'LinkedIn' and u.account_id is not distinct from li.organization_urn
