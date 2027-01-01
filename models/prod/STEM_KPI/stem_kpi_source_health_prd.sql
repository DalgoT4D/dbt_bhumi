{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Is each source ready for this year's dashboard? One row per source, for the STEM data owner.
-- the scorecard reads this table to tell "no activity" apart from "sheet not updated yet".
-- a row counts as current when it falls in the financial year of today's date (IST).
-- status
--   Up to date              has current-year rows and a recent entry
--   Standing list           an undated list (teachers, clubs) used as it stands
--   Not updated recently    has current-year rows, but none in the last 30 days
--   Pilot data only         assessments cover under 5% of enrolled STEM students
--   Only earlier-year data  has rows, but none for the current year
--   Empty                   has no rows

with today as (
    select
        (now() at time zone 'Asia/Kolkata')::date as as_of_date,
        {{ financial_year_start_year("(now() at time zone 'Asia/Kolkata')") }} as current_fy
),

records as (
    select
        'kindkart_classes' as source_key,
        {{ financial_year_start_year('session_date') }} as fy_start_year,
        session_date as record_date
    from {{ ref('stem_kpi_sessions_int') }}
    union all
    select
        'club_activities' as source_key,
        {{ financial_year_start_year('activity_date') }} as fy_start_year,
        case when is_completed then activity_date end as record_date
    from {{ ref('stem_kpi_club_activities_stg') }}
    union all
    select
        'teacher_led_classes' as source_key,
        {{ financial_year_start_year('class_date') }} as fy_start_year,
        class_date as record_date
    from {{ ref('stem_kpi_teacher_led_classes_stg') }}
    union all
    select
        'adv_exposure' as source_key,
        {{ financial_year_start_year('event_date') }} as fy_start_year,
        event_date as record_date
    from {{ ref('stem_kpi_adv_exposure_stg') }}
    union all
    select
        'volunteers' as source_key,
        {{ financial_year_start_year('engagement_month') }} as fy_start_year,
        engagement_month as record_date
    from {{ ref('stem_kpi_volunteers_stg') }}
    union all
    select
        'teacher_champions' as source_key,
        fy_start_year,
        null::date as record_date
    from {{ ref('stem_kpi_teacher_champions_stg') }}
    union all
    select
        'tcm' as source_key,
        fy_start_year,
        null::date as record_date
    from {{ ref('stem_kpi_tcm_stg') }}
    union all
    select
        'teachers_count' as source_key,
        fy_start_year,
        null::date as record_date
    from {{ ref('stem_kpi_teachers_count_stg') }}
    union all
    select
        'clubs' as source_key,
        sheet_fy_start_year as fy_start_year,
        null::date as record_date
    from {{ ref('stem_kpi_clubs_stg') }}
    union all
    select
        'scholarships' as source_key,
        fy_start_year,
        null::date as record_date
    from {{ ref('stem_kpi_scholarships_stg') }}
    union all
    select
        'kindkart_assessments' as source_key,
        left(t.academic_year, 4)::integer as fy_start_year,
        (t.created_at at time zone 'Asia/Kolkata')::date as record_date
    from {{ ref('mis_assess_totals_int') }} as t
    where lower(t.project_name) = 'stem'
),

-- last time Airbyte delivered each source
syncs as (
    select
        'kindkart_classes' as source_key,
        max(_airbyte_extracted_at) as last_synced_at
    from {{ source('mis_raw_data', 'Sessions') }}
    union all
    select
        'kindkart_students' as source_key,
        max(_airbyte_extracted_at) as last_synced_at
    from {{ source('mis_raw_data', 'Students') }}
    union all
    select
        'kindkart_assessments' as source_key,
        max(_airbyte_extracted_at) as last_synced_at
    from {{ source('mis_raw_data', 'Assessment_Totals') }}
    union all
    select
        'club_activities' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_club_activities_stg') }}
    union all
    select
        'teacher_led_classes' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_teacher_led_classes_stg') }}
    union all
    select
        'adv_exposure' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_adv_exposure_stg') }}
    union all
    select
        'volunteers' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_volunteers_stg') }}
    union all
    select
        'teacher_champions' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_teacher_champions_stg') }}
    union all
    select
        'tcm' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_tcm_stg') }}
    union all
    select
        'teachers_count' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_teachers_count_stg') }}
    union all
    select
        'clubs' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_clubs_stg') }}
    union all
    select
        'scholarships' as source_key,
        max(extracted_at) as last_synced_at
    from {{ ref('stem_kpi_scholarships_stg') }}
),

enrolled as (
    select sum(students_enrolled) as students_enrolled
    from {{ ref('stem_kpi_schools_int') }}
),

counts as (
    select
        r.source_key,
        count(*) as total_rows,
        count(*) filter (where r.fy_start_year = t.current_fy) as current_fy_rows,
        count(*) filter (where r.fy_start_year < t.current_fy) as earlier_fy_rows,
        count(*) filter (where r.fy_start_year is null) as undated_rows,
        min(r.record_date) filter (where r.fy_start_year = t.current_fy) as first_current_record,
        max(r.record_date) filter (where r.record_date <= t.as_of_date) as latest_record
    from records as r
    cross join today as t
    group by r.source_key
    union all
    -- enrolment is a live list, not a log of records
    select
        'kindkart_students' as source_key,
        e.students_enrolled as total_rows,
        e.students_enrolled as current_fy_rows,
        0 as earlier_fy_rows,
        0 as undated_rows,
        null::date as first_current_record,
        null::date as latest_record
    from enrolled as e
),

sources as (
    select *
    from (
        -- noqa: disable=LT02
        values
            ('kindkart_classes', 1, 'Kindkart', 'Kindkart - Sessions and attendance', false),
            ('kindkart_students', 2, 'Kindkart', 'Kindkart - Students', true),
            ('kindkart_assessments', 3, 'Kindkart', 'Kindkart - Assessments', false),
            ('club_activities', 4, 'Google Sheet', 'STEM Club Tracker - List of Activities', false),
            ('clubs', 5, 'Google Sheet', 'STEM Club Tracker - List of Clubs', true),
            ('teachers_count', 6, 'Google Sheet', 'Teachers count', true),
            ('teacher_champions', 7, 'Google Sheet', 'STEM Teacher Champions', false),
            ('teacher_led_classes', 8, 'Google Sheet', 'Teacher Led STEM Classes', false),
            ('tcm', 9, 'Google Sheet', 'TCM Tracker', false),
            ('adv_exposure', 10, 'Google Sheet', 'Advanced STEM Exposure Details', false),
            ('volunteers', 11, 'Google Sheet', 'Volunteer Engagement x STP Schools', false),
            ('scholarships', 12, 'Google Sheet', 'No of Scholarship Students Details', false)
    ) as s (source_key, display_order, source_system, source_name, is_standing_list)
    -- noqa: enable=LT02
),

graded as (
    select
        s.*,
        t.as_of_date,
        {{ financial_year_label('t.current_fy', 'fy_short') }} as current_fy_label,
        coalesce(c.total_rows, 0) as total_rows,
        coalesce(c.current_fy_rows, 0) as current_fy_rows,
        coalesce(c.earlier_fy_rows, 0) as earlier_fy_rows,
        coalesce(c.undated_rows, 0) as undated_rows,
        c.first_current_record,
        c.latest_record,
        (y.last_synced_at at time zone 'Asia/Kolkata')::timestamp(0) as last_synced_at_ist,
        e.students_enrolled,
        case
            when coalesce(c.total_rows, 0) = 0 then 'Empty'
            when c.current_fy_rows = 0 then 'Only earlier-year data'
            when s.source_key = 'kindkart_assessments' and c.current_fy_rows < 0.05 * e.students_enrolled
                then 'Pilot data only'
            when s.is_standing_list then 'Standing list'
            when c.latest_record is not null and c.latest_record < t.as_of_date - 30 then 'Not updated recently'
            else 'Up to date'
        end as source_status
    from sources as s
    cross join today as t
    cross join enrolled as e
    left join counts as c
        on s.source_key = c.source_key
    left join syncs as y
        on s.source_key = y.source_key
)

select
    source_key,
    display_order,
    source_system,
    source_name,
    source_status,
    source_status in ('Up to date', 'Standing list') as is_ready,
    case source_status
        when 'Empty' then 'Sheet is empty. Enter the ' || current_fy_label || ' records.'
        when 'Only earlier-year data'
            then
                'None of the ' || total_rows::text || ' rows belong to ' || current_fy_label
                || '. Enter this year''s records.'
        when 'Pilot data only'
            then
                'Scores exist for ' || current_fy_rows::text || ' of ' || students_enrolled::text
                || ' enrolled students. Upload the full assessment round.'
        when 'Not updated recently'
            then 'Nothing recorded since ' || to_char(latest_record, 'DD Mon YYYY') || '. Bring the sheet up to date.'
        when 'Standing list' then 'Check that the list is still correct for ' || current_fy_label || '.'
        else
            case
                when undated_rows > 0 then 'Add a date to ' || undated_rows::text || ' undated records.'
                else 'None'
            end
    end as action_needed,
    current_fy_label,
    total_rows,
    current_fy_rows,
    earlier_fy_rows,
    undated_rows,
    first_current_record,
    latest_record,
    last_synced_at_ist,
    as_of_date
from graded
