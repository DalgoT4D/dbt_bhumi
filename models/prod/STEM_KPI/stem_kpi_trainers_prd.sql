{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- STEM trainers, one row per person, with their latest competency (TCM) rating and their classes
-- in the current financial year since Kindkart went live. rating_fy_label says which year the
-- rating belongs to; show it next to the rating.

with today as (
    select (now() at time zone 'Asia/Kolkata')::date as as_of_date
),

activity as (
    select
        s.trainer_id,
        count(*) as classes_planned,
        sum(s.conducted_count) as classes_conducted,
        count(*) filter (where s.is_status_not_updated) as classes_to_close,
        count(distinct s.school_id) as schools_covered,
        string_agg(distinct s.donor, ', ') as donors,
        sum(s.students_present) as students_present,
        sum(s.students_marked) as students_marked,
        max(s.session_date) filter (where s.conducted_count = 1) as last_class_date
    from {{ ref('stem_kpi_sessions_prd') }} as s
    cross join today
    where
        s.is_counted
        and s.fy_start_year = {{ financial_year_start_year('today.as_of_date') }}
    group by s.trainer_id
)

select
    md5(coalesce(t.trainer_id, t.trainer_name)) as trainer_key,
    t.trainer_id,
    t.trainer_name,
    t.trainer_status,
    t.manager,
    t.district,
    a.donors,
    t.found_in,
    {{ financial_year_label('t.rating_fy_start_year', 'fy_short') }} as rating_fy_label,
    t.rating_baseline,
    t.rating_q2,
    t.rating_q3,
    t.rating_q4,
    t.consolidated_rating,
    t.competency_level,
    coalesce('Level ' || t.competency_level::text, 'Not rated') as competency_level_label,
    t.is_level_3_plus,
    t.improvement_since_baseline,
    coalesce(a.schools_covered, 0) as schools_covered,
    coalesce(a.classes_planned, 0) as classes_planned,
    coalesce(a.classes_conducted, 0) as classes_conducted,
    round(100.0 * a.classes_conducted / nullif(a.classes_planned, 0), 1) as classes_conducted_pct,
    coalesce(a.classes_to_close, 0) as classes_to_close,
    round(100.0 * a.students_present / nullif(a.students_marked, 0), 1) as attendance_pct,
    a.last_class_date
from {{ ref('stem_kpi_trainers_int') }} as t
left join activity as a
    on t.trainer_id = a.trainer_id
