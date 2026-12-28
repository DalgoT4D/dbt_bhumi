{{ config(
  materialized='table',
  tags=["marcomms", "int"]
) }}

{#- ---------------------------------------------------------------------------------------
    Content series rules - edit HERE when the team changes how a series is tagged.
    Patterns are Postgres case-insensitive regexes matched against the caption.

    Humans of Bhumi: the series runs on its own account, @humans.bhumi, which is NOT yet
    connected to Airbyte. Until it is, the KPI counts the @bhumiorg cross-posts, which carry
    #HumansOfBhumi or "Humans of Bhumi" in the caption (172 posts, 2020 - Dec 2025). Once
    @humans.bhumi is added to the Instagram connection, every post from it counts as well.

    Stories of change (the "Impact Stories Published" KPI): posts tagged #StoriesOfChange.
    The bare phrase "story of change" is deliberately NOT matched - it also appears in
    campaign promotions (e.g. Bhumi Campus Awards: "Your story of change deserves a national
    platform"). Fellow-voice series such as #BhumiFellowSpeaks and #FellowChronicles are left
    out until the team confirms they count as impact stories; add them to the pattern if so.
------------------------------------------------------------------------------------------ -#}
{%- set humans_of_bhumi_pattern = '#humansofbhumi|humans\s*of\s*bhumi' -%}
{%- set humans_of_bhumi_account = 'humans.bhumi' -%}
{%- set impact_story_pattern = '#storiesofchange' -%}

-- Instagram posts with their lifetime insights and content-series flags, one row per post.
-- likes and comments come from the media object, which is populated for every format; the
-- insights stream agrees with it wherever both exist but is NULL for carousels.
-- total_engagements = likes + comments + saves + shares (missing metrics count as 0).
-- IMPORTANT - reach only covers ~2 years: Meta keeps about two years of impression data, so a
-- post's "lifetime" reach collapses once it is ~720 days old (Jan 2025 posts: median reach
-- ~900; Dec 2024: 40-400 and falling; 2019-2023: 0-6). reach is therefore NULL when the post
-- was more than 720 days old at the insights sync, with Meta's figure kept in
-- reach_as_reported, and engagement_rate_pct follows reach. Because the window rolls forward,
-- posts drop out of reach reporting as they age; aggregate reach for a period is only sound
-- for periods within roughly the last two years. Likes and comments do not decay.
-- insight figures are lifetime-to-date, so recent posts keep growing for a few days.

with media as (
    select * from {{ ref('marcomms_ig_media_stg') }}
),

insights as (
    select * from {{ ref('marcomms_ig_media_insights_stg') }}
),

joined as (
    select
        m.media_id,
        m.business_account_id,
        m.username,
        m.posted_at,
        m.posted_date,
        m.media_type,
        m.media_product_type,
        m.content_format,
        m.caption,
        (
            select string_agg(distinct lower(t.tag[1]), ' ' order by lower(t.tag[1]))
            from regexp_matches(m.caption, '#(\w+)', 'g') as t (tag)
        ) as hashtags,
        m.permalink,
        coalesce(m.caption ~* '{{ humans_of_bhumi_pattern }}', false)
        or coalesce(m.username = '{{ humans_of_bhumi_account }}', false) as is_humans_of_bhumi,
        coalesce(m.caption ~* '{{ impact_story_pattern }}', false) as is_impact_story,
        i.media_id is not null as has_insights,
        (i.extracted_at at time zone 'Asia/Kolkata')::date - m.posted_date as post_age_days_at_sync,
        coalesce(
            i.reach is not null
            and (i.extracted_at at time zone 'Asia/Kolkata')::date - m.posted_date <= 720,
            false
        ) as is_reach_reliable,
        i.reach as reach_as_reported,
        coalesce(m.like_count, i.likes) as likes,
        coalesce(m.comments_count, i.comments) as comments,
        i.saves,
        i.shares,
        i.follows,
        i.profile_visits,
        i.reels_avg_watch_time_sec,
        i.reels_total_watch_time_sec
    from media as m
    left join insights as i on m.media_id = i.media_id
)

select
    media_id,
    business_account_id,
    username,
    posted_at,
    posted_date,
    media_type,
    media_product_type,
    content_format,
    case
        when is_humans_of_bhumi then 'Humans of Bhumi'
        when is_impact_story then 'Stories of Change'
        else 'Other'
    end as content_series,
    is_humans_of_bhumi,
    is_impact_story,
    left(btrim(split_part(caption, E'\n', 1)), 150) as post_title,
    hashtags,
    caption,
    permalink,
    has_insights,
    post_age_days_at_sync,
    is_reach_reliable,
    case when is_reach_reliable then reach_as_reported end as reach,
    reach_as_reported,
    likes,
    comments,
    saves,
    shares,
    follows,
    profile_visits,
    reels_avg_watch_time_sec,
    reels_total_watch_time_sec,
    coalesce(likes, 0) + coalesce(comments, 0) + coalesce(saves, 0) + coalesce(shares, 0) as total_engagements,
    case
        when is_reach_reliable
            then
                round(
                    100.0 * (coalesce(likes, 0) + coalesce(comments, 0) + coalesce(saves, 0) + coalesce(shares, 0))
                    / nullif(reach_as_reported, 0),
                    2
                )
    end as engagement_rate_pct
from joined
