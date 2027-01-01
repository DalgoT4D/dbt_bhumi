{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- STEM club activities, one row per activity in the tracker sheet.
-- use is_completed = true for what was delivered. The manager is the trainer's Kindkart manager,
-- or the district's main manager when the trainer is blank or not recognised.

select
    md5(a.sheet_fy_start_year::text || '|' || a.row_no::text) as activity_key,
    a.activity_date,
    cal.fy_label,
    cal.fy_start_year,
    cal.fy_quarter,
    cal.fy_quarter_label,
    cal.month_start_date,
    cal.month_label,
    cal.fy_month_no,
    cal.is_current_fy,
    a.planned_date,
    a.actual_date,
    a.activity_status,
    a.is_completed,
    1 as activity_count,
    a.activity_type,
    a.stem_goal,
    a.school_name,
    a.school_key,
    coalesce(a.donor, 'Not recorded') as donor,
    coalesce(a.district, 'Not recorded') as district,
    coalesce(t.manager, dm.manager, 'Not recorded') as manager,
    coalesce(t.trainer_name, initcap(a.trainer_name_raw), 'Not recorded') as trainer_name,
    a.students_engaged,
    a.teachers_engaged
from {{ ref('stem_kpi_club_activities_stg') }} as a
inner join {{ ref('marcomms_calendar_int') }} as cal
    on a.activity_date = cal.calendar_date
left join {{ ref('stem_kpi_trainer_names_int') }} as n
    on a.trainer_key = n.trainer_key
left join {{ ref('stem_kpi_trainers_int') }} as t
    on n.trainer_id = t.trainer_id
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on a.district = dm.district
where cal.fy_start_year >= {{ var('stem_kpi_first_fy') }}
