{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Scholarship students, one row per student, without names or contact details.
-- empty until the team fills the scholarship sheet.

select
    s.fy_start_year,
    {{ financial_year_label('s.fy_start_year', 'fy_short') }} as fy_label,
    s.student_key,
    1 as student_count,
    s.school_name,
    coalesce(s.donor, 'Not recorded') as donor,
    coalesce(s.district, 'Not recorded') as district,
    coalesce(t.manager, dm.manager, 'Not recorded') as manager,
    coalesce(t.trainer_name, initcap(s.trainer_name_raw), 'Not recorded') as trainer_name,
    s.current_grade,
    s.academic_marks,
    s.awarded_for,
    s.scholarship_amount
from {{ ref('stem_kpi_scholarships_stg') }} as s
left join {{ ref('stem_kpi_trainer_names_int') }} as n
    on s.trainer_key = n.trainer_key
left join {{ ref('stem_kpi_trainers_int') }} as t
    on n.trainer_id = t.trainer_id
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on s.district = dm.district
