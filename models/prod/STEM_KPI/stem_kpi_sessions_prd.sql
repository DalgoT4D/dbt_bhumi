{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- STEM classes, one row per Kindkart session, for class, school, trainer and city charts.
-- keep is_counted = true for every KPI figure; the rest are kept so the team can find and fix
-- repeats, undated sessions and sessions never marked as completed.
--   planned    count(*)                                     where is_counted
--   conducted  sum(conducted_count)                         where is_counted
--   rate       sum(conducted_count) / count(*)              where is_counted
--   attendance sum(students_present) / sum(students_marked) where is_counted

select
    s.session_id,
    s.session_date,
    cal.fy_label,
    cal.fy_start_year,
    cal.fy_quarter,
    cal.fy_quarter_label,
    cal.month_start_date,
    cal.month_label,
    cal.fy_month_no,
    cal.is_current_fy,
    s.session_outcome,
    s.kindkart_status,
    s.is_counted,
    1 as planned_count,
    s.is_conducted::integer as conducted_count,
    s.is_status_not_updated,
    s.is_duplicate_slot,
    s.grade,
    s.topic_name,
    s.school_id,
    s.school_name,
    s.donor,
    s.city,
    s.district,
    s.state,
    s.manager,
    s.trainer_id,
    s.trainer_name,
    s.students_marked,
    s.students_present,
    round(100.0 * s.students_present / nullif(s.students_marked, 0), 1) as attendance_pct
from {{ ref('stem_kpi_sessions_int') }} as s
left join {{ ref('marcomms_calendar_int') }} as cal
    on s.session_date = cal.calendar_date
where
    s.session_date is null
    or cal.fy_start_year >= {{ var('stem_kpi_first_fy') }}
