{{ config(
  materialized='table',
  tags=["marcomms", "prod"]
) }}

-- Instagram and LinkedIn follower series for the Marcomms dashboard, one row per platform per
-- account per day with any follower figure, with FY / quarter / month columns.
-- how to chart it:
--   follower growth in a period  sum(new_followers) for Instagram (gross new follows),
--                                sum(net_follower_change) for LinkedIn (net).
--   follower total at period end filter is_month_end_snapshot / is_quarter_end_snapshot /
--                                is_fy_end_snapshot and take total_followers. These flag the
--                                LAST snapshot inside the period, which for the current period
--                                is the latest one so far.
-- never sum total_followers - it is a running total, not a flow.
-- history is short and grows one day per pipeline run; see marcomms_social_followers_daily_int.

with followers as (
    select * from {{ ref('marcomms_social_followers_daily_int') }}
),

calendar as (
    select * from {{ ref('marcomms_calendar_int') }}
),

joined as (
    select
        f.*,
        c.fy_label,
        c.fy_start_year,
        c.fy_quarter,
        c.fy_quarter_label,
        c.month_start_date,
        c.month_label,
        c.fy_month_no,
        c.week_start_date
    from followers as f
    left join calendar as c on f.metric_date = c.calendar_date
)

select
    metric_date,
    fy_label,
    fy_start_year,
    fy_quarter,
    fy_quarter_label,
    month_start_date,
    month_label,
    fy_month_no,
    week_start_date,
    platform,
    account_id,
    account_name,
    total_followers,
    new_followers,
    net_follower_change,
    days_since_previous_snapshot,
    is_follower_data_pending,
    daily_reach,
    reach_7d,
    reach_28d,
    coalesce(total_followers is not null and metric_date = max(metric_date) filter (where total_followers is not null) over (
        partition by platform, account_id, month_start_date
    ), false) as is_month_end_snapshot,
    coalesce(total_followers is not null and metric_date = max(metric_date) filter (where total_followers is not null) over (
        partition by platform, account_id, fy_quarter_label
    ), false) as is_quarter_end_snapshot,
    coalesce(total_followers is not null and metric_date = max(metric_date) filter (where total_followers is not null) over (
        partition by platform, account_id, fy_label
    ), false) as is_fy_end_snapshot
from joined
