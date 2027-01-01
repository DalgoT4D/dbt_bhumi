{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Teachers per STEM school from the teacher count sheet, one row per sheet row.
-- the sheet has no donor or trainer column, so those filters cannot apply here.

select
    t.fy_start_year,
    {{ financial_year_label('t.fy_start_year', 'fy_short') }} as fy_label,
    t.row_no,
    t.school_name,
    t.is_school_name_repeated,
    coalesce(t.district, 'Not recorded') as district,
    t.state,
    coalesce(dm.manager, 'Not recorded') as manager,
    t.teachers_including_hm,
    t.targeted_teachers,
    t.teachers_assessed_q2,
    t.teachers_assessed_q3,
    t.teachers_assessed_q4
from {{ ref('stem_kpi_teachers_count_stg') }} as t
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on t.district = dm.district
