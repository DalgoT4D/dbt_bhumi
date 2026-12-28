{{ config(
  materialized='incremental',
  incremental_strategy='delete+insert',
  unique_key=['business_account_id', 'insight_date'],
  on_schema_change='append_new_columns',
  full_refresh=false,
  tags=["marcomms", "staging"]
) }}

-- Instagram daily account insights, one row per business account per day.
-- IMPORTANT - history: Meta only serves these metrics for the last 30 days (follower_count is
-- refused for anything older), and the Airbyte stream is a full-refresh overwrite of that
-- rolling window. Each dbt run upserts the current 30 days, so a day's figure keeps being
-- corrected while it is still in the window and is then frozen here. The first run, on
-- 2026-12-24, captured 2026-11-23 onward; nothing earlier can be recovered from the API.
-- full_refresh=false for the same reason as marcomms_ig_account_stg.
-- IMPORTANT - dates: Meta's end_time (the source "date") marks the END of the reported day in
-- Pacific time, e.g. 2026-11-24 08:00 UTC is midnight PST closing 23 Nov. insight_date is that
-- Pacific day: one second before end_time, converted to America/Los_Angeles, so the rule also
-- holds through daylight saving (07:00 UTC end_times).
-- IMPORTANT - pending days: the most recent ~2 days arrive as follower_count 0 with an empty
-- online_followers object until Meta finalises them. Those are NOT real zeros, so new_followers
-- is NULL for them and is_follower_data_pending is true; a later sync overwrites them.

with source as (
    select
        nullif(btrim(business_account_id::text), '') as business_account_id,
        nullif(btrim(page_id::text), '') as facebook_page_id,
        date as end_time,
        (((date - interval '1 second') at time zone 'America/Los_Angeles'))::date as insight_date,
        reach::bigint as reach,
        reach_week::bigint as reach_7d,
        reach_days_28::bigint as reach_28d,
        follower_count::bigint as follower_count_raw,
        coalesce(online_followers::jsonb = '{}'::jsonb, true) as is_online_followers_empty,
        _airbyte_extracted_at as extracted_at
    from {{ source('marcomms_instagram', 'user_insights') }}
    where date is not null
),

flagged as (
    select
        *,
        coalesce(follower_count_raw, 0) = 0 and is_online_followers_empty as is_follower_data_pending,
        row_number() over (
            partition by business_account_id, insight_date
            order by extracted_at desc
        ) as row_rank
    from source
    where business_account_id is not null
)

select
    business_account_id,
    insight_date,
    end_time,
    facebook_page_id,
    reach,
    reach_7d,
    reach_28d,
    follower_count_raw,
    case when not is_follower_data_pending then follower_count_raw end as new_followers,
    is_follower_data_pending,
    extracted_at
from flagged
where row_rank = 1
