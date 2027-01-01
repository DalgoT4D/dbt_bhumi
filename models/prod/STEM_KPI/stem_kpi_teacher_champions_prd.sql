{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Teacher champion scores, one row per teacher scored, without naming the teacher.
-- shows every year in the sheets; always show fy_label beside the figures, because the latest
-- scores may belong to last year.

select
    md5(t.fy_start_year::text || '|' || coalesce(t.row_no::text, t.teacher_name) || '|' || t.school_key)
        as score_key,
    t.fy_start_year,
    {{ financial_year_label('t.fy_start_year', 'fy_short') }} as fy_label,
    'Q' || t.fy_quarter_no::text as scoring_quarter,
    t.fy_start_year = max(t.fy_start_year) over () as is_latest_scores,
    1 as teacher_count,
    t.is_champion::integer as champion_count,
    t.champion_level,
    'Level ' || t.champion_level::text as champion_level_label,
    t.champion_category,
    t.school_name,
    coalesce(t.donor, 'Not recorded') as donor,
    coalesce(t.district, 'Not recorded') as district,
    coalesce(dm.manager, 'Not recorded') as manager,
    t.subject_handled,
    t.total_score,
    t.score_facilitation,
    t.score_student_engagement,
    t.score_lab_ownership,
    t.score_innovation,
    t.score_training_participation,
    t.score_leadership,
    t.score_documentation
from {{ ref('stem_kpi_teacher_champions_stg') }} as t
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on t.district = dm.district
