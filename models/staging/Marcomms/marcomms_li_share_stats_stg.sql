{{ config(
  materialized='incremental',
  incremental_strategy='delete+insert',
  unique_key=['organization_urn', 'snapshot_date'],
  on_schema_change='append_new_columns',
  full_refresh=false,
  tags=["marcomms", "staging"]
) }}

-- LinkedIn page share statistics, one row per organisation per day (IST) the sync ran.
-- the source is a single row of cumulative totals, overwritten every sync, so like
-- marcomms_li_followers_stg this model keeps the daily history (from 2026-12-24) and is
-- protected from --full-refresh.
-- IMPORTANT: these are the totals LinkedIn returns when no time window is requested. They are
-- not a KPI and are not differenced into period figures downstream, because LinkedIn does not
-- document that window precisely enough to treat day-on-day differences as "impressions this
-- period". Use them as a current-reach context figure only.
-- engagement_rate is LinkedIn's own ratio (as a fraction, e.g. 0.129 = 12.9%).

with source as (
    select
        nullif(btrim("organizationalEntity"::text), '') as organization_urn,
        ("totalShareStatistics"::jsonb ->> 'impressionCount')::bigint as total_impressions,
        ("totalShareStatistics"::jsonb ->> 'uniqueImpressionsCount')::bigint as total_unique_impressions,
        ("totalShareStatistics"::jsonb ->> 'clickCount')::bigint as total_clicks,
        ("totalShareStatistics"::jsonb ->> 'likeCount')::bigint as total_likes,
        ("totalShareStatistics"::jsonb ->> 'commentCount')::bigint as total_comments,
        ("totalShareStatistics"::jsonb ->> 'shareCount')::bigint as total_shares,
        ("totalShareStatistics"::jsonb ->> 'shareMentionsCount')::bigint as total_share_mentions,
        ("totalShareStatistics"::jsonb ->> 'commentMentionsCount')::bigint as total_comment_mentions,
        ("totalShareStatistics"::jsonb ->> 'engagement')::numeric as engagement_rate,
        _airbyte_extracted_at as extracted_at,
        (_airbyte_extracted_at at time zone 'Asia/Kolkata')::date as snapshot_date
    from {{ source('marcomms_linkedin', 'share_statistics') }}
),

latest_per_day as (
    select
        *,
        row_number() over (
            partition by organization_urn, snapshot_date
            order by extracted_at desc
        ) as row_rank
    from source
    where organization_urn is not null
)

select
    organization_urn,
    snapshot_date,
    total_impressions,
    total_unique_impressions,
    total_clicks,
    total_likes,
    total_comments,
    total_shares,
    total_share_mentions,
    total_comment_mentions,
    engagement_rate,
    extracted_at
from latest_per_day
where row_rank = 1
