{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Student learning levels from Kindkart assessments, one row per school, grade, subject and
-- assessment round, plus an "Overall" row per school, grade and round.
-- weight averages by students_assessed: sum(avg_score_pct * students_assessed) /
-- sum(students_assessed). STEM assessments only; each round counts in the academic year it
-- assesses, whenever it was uploaded.

with subject_marks as (
    select
        m.academic_year,
        m.period_label,
        m.period_order,
        m.grade,
        m.subject_name,
        m.school_id,
        m.student_id,
        m.percentage,
        m.level
    from {{ ref('mis_assess_marks_int') }} as m
    where lower(m.project_name) = 'stem'
    union all
    select
        t.academic_year,
        t.period_label,
        t.period_order,
        t.grade,
        'Overall' as subject_name,
        t.school_id,
        t.student_id,
        t.overall_percentage as percentage,
        null::text as level
    from {{ ref('mis_assess_totals_int') }} as t
    where lower(t.project_name) = 'stem'
)

select
    left(m.academic_year, 4)::integer as fy_start_year,
    'FY ' || m.academic_year as fy_label,
    m.period_label as assessment_period,
    m.period_order as assessment_period_order,
    m.grade,
    m.subject_name,
    m.school_id,
    sc.school_name,
    sc.donor,
    sc.city,
    sc.district,
    sc.manager,
    count(distinct m.student_id) as students_assessed,
    round(avg(m.percentage), 1) as avg_score_pct,
    round(min(m.percentage), 1) as min_score_pct,
    round(max(m.percentage), 1) as max_score_pct,
    count(*) filter (where m.level ~* '^emergent|^below') as students_below_grade_level,
    count(*) filter (where m.level ~* '^intermediate') as students_intermediate,
    count(*) filter (where m.level ~* '^at |^above|^advanced') as students_at_or_above_grade_level
from subject_marks as m
inner join {{ ref('stem_kpi_schools_int') }} as sc
    on m.school_id = sc.school_id
group by
    m.academic_year, m.period_label, m.period_order, m.grade, m.subject_name,
    m.school_id, sc.school_name, sc.donor, sc.city, sc.district, sc.manager
