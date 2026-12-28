{{ config(
  materialized='table',
  tags=["marcomms", "int"]
) }}

-- Impact stories pipeline, one row per story EVENT, unioning the two places a story of change
-- shows up:
--   story_stage 'Submitted'  a story sent in through the Jotform story form (Google Sheet),
--                            dated by submission. Repeat submissions of the same story are
--                            kept but flagged is_duplicate_submission.
--   story_stage 'Published'  an Instagram post tagged #StoriesOfChange, dated by posting.
-- the two are NOT linked: the sheet records publication only as cell colour, which does not
-- sync, and posts carry no story code. A story that was submitted and later posted therefore
-- appears once per stage, so count within a stage, never across both.
-- LinkedIn posts are not synced, so 'Published' covers Instagram only.
-- free-text personal data stays out (see marcomms_impact_stories_stg); story_title is the
-- post's first line or the first 150 characters of the submitted summary.

with submitted as (
    select
        'form-' || submission_id as story_event_id,
        'Submitted' as story_stage,
        'Story form' as channel,
        submitted_date as event_date,
        story_date,
        story_code,
        program,
        donor_name,
        location,
        key_impact_metric,
        has_consent,
        has_photo,
        is_duplicate_submission,
        left(regexp_replace(story_summary, '\s+', ' ', 'g'), 150) as story_title,
        null::text as permalink,
        null::text as content_format,
        null::bigint as reach,
        null::bigint as total_engagements
    from {{ ref('marcomms_impact_stories_stg') }}
),

published as (
    select
        'ig-' || media_id as story_event_id,
        'Published' as story_stage,
        'Instagram' as channel,
        posted_date as event_date,
        null::date as story_date,
        null::text as story_code,
        null::text as program,
        null::text as donor_name,
        null::text as location,
        null::text as key_impact_metric,
        null::boolean as has_consent,
        null::boolean as has_photo,
        false as is_duplicate_submission,
        post_title as story_title,
        permalink,
        content_format,
        reach,
        total_engagements
    from {{ ref('marcomms_ig_posts_int') }}
    where is_impact_story
)

select * from submitted
union all
select * from published
