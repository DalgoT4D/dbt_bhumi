{{ config(
  materialized='table',
  tags=["marcomms", "prod"]
) }}

-- Impact stories for the Marcomms dashboard, one row per story event, with FY / quarter / month
-- columns on event_date (submission date for 'Submitted', posting date for 'Published').
-- count rows WITHIN one story_stage - the two stages are not linked, so a story that was
-- submitted and later posted appears once in each (see marcomms_impact_stories_int).
-- filter out is_duplicate_submission when counting submissions; the scorecard does.
-- programme, donor and location exist only on submissions; Instagram posts carry reach and
-- engagement instead.

with stories as (
    select * from {{ ref('marcomms_impact_stories_int') }}
),

calendar as (
    select * from {{ ref('marcomms_calendar_int') }}
)

select
    s.story_event_id,
    s.story_stage,
    s.channel,
    s.event_date,
    c.fy_label,
    c.fy_start_year,
    c.fy_quarter,
    c.fy_quarter_label,
    c.month_start_date,
    c.month_label,
    c.fy_month_no,
    s.story_date,
    s.story_code,
    s.story_title,
    s.program,
    s.donor_name,
    s.location,
    s.key_impact_metric,
    s.has_consent,
    s.has_photo,
    s.is_duplicate_submission,
    s.permalink,
    s.content_format,
    s.reach,
    s.total_engagements
from stories as s
left join calendar as c on s.event_date = c.calendar_date
