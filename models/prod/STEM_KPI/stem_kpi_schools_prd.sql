{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- STEM school directory, one row per Kindkart school, with its activity for the current financial
-- year since Kindkart went live.

with today as (
    select (now() at time zone 'Asia/Kolkata')::date as as_of_date
),

current_fy as (
    select {{ financial_year_start_year('as_of_date') }} as fy_start_year
    from today
),

activity as (
    select
        s.school_id,
        count(*) as classes_planned,
        sum(s.conducted_count) as classes_conducted,
        count(*) filter (where s.is_status_not_updated) as classes_to_close,
        sum(s.students_present) as students_present,
        sum(s.students_marked) as students_marked,
        max(s.session_date) filter (where s.conducted_count = 1) as last_class_date
    from {{ ref('stem_kpi_sessions_prd') }} as s
    inner join current_fy as f
        on s.fy_start_year = f.fy_start_year
    where s.is_counted
    group by s.school_id
),

rated as (
    select
        sc.*,
        f.fy_start_year,
        coalesce(a.classes_planned, 0) as classes_planned,
        coalesce(a.classes_conducted, 0) as classes_conducted,
        coalesce(a.classes_to_close, 0) as classes_to_close,
        round(a.classes_conducted::numeric / nullif(a.classes_planned, 0), 4) as conducted_share,
        round(100.0 * a.students_present / nullif(a.students_marked, 0), 1) as attendance_pct,
        a.last_class_date
    from {{ ref('stem_kpi_schools_int') }} as sc
    cross join current_fy as f
    left join activity as a
        on sc.school_id = a.school_id
)

select
    r.school_id,
    r.school_name,
    r.school_status,
    r.donor,
    r.city,
    r.district,
    r.state,
    r.manager,
    r.trainer_names,
    r.trainer_count,
    r.grades_covered,
    r.students_enrolled,
    r.girls_enrolled,
    r.boys_enrolled,
    {{ financial_year_label('r.fy_start_year', 'fy_short') }} as fy_label,
    r.classes_planned,
    r.classes_conducted,
    round(100 * r.conducted_share, 1) as classes_conducted_pct,
    r.classes_to_close,
    r.attendance_pct,
    r.last_class_date
from rated as r
