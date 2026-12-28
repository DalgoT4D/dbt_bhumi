{{ config(
  materialized='table',
  tags=["marcomms", "staging"]
) }}

-- Instagram post insights, one row per post, LIFETIME totals as of the latest sync.
-- metrics Meta does not offer for a format are NULL, not 0: reels have no follows or profile
-- visits, image and carousel posts have no watch time, and feed videos (pre-reels) carry almost
-- nothing. likes and comments are NULL for carousels - use marcomms_ig_media_stg for those.
-- total_interactions is NULL for almost every post in the source, so engagement is summed
-- downstream from the individual metrics instead.
-- watch times arrive in milliseconds and are converted to seconds.

with source as (
    select
        nullif(btrim(id::text), '') as media_id,
        nullif(btrim(business_account_id::text), '') as business_account_id,
        reach::bigint as reach,
        likes::bigint as likes,
        comments::bigint as comments,
        saved::bigint as saves,
        shares::bigint as shares,
        follows::bigint as follows,
        profile_visits::bigint as profile_visits,
        total_interactions::bigint as total_interactions,
        round(ig_reels_avg_watch_time::numeric / 1000.0, 2) as reels_avg_watch_time_sec,
        round(ig_reels_video_view_total_time::numeric / 1000.0, 2) as reels_total_watch_time_sec,
        _airbyte_extracted_at as extracted_at
    from {{ source('marcomms_instagram', 'media_insights') }}
),

deduped as (
    select
        *,
        row_number() over (partition by media_id order by extracted_at desc) as row_rank
    from source
    where media_id is not null
)

select
    media_id,
    business_account_id,
    reach,
    likes,
    comments,
    saves,
    shares,
    follows,
    profile_visits,
    total_interactions,
    reels_avg_watch_time_sec,
    reels_total_watch_time_sec,
    extracted_at
from deduped
where row_rank = 1
