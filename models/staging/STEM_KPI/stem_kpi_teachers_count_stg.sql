{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Teachers per STEM school (sheet "Teachers count"), one row per sheet row.
-- a standing list: it has no dates, so it counts for the year the sheet is registered under.
-- three school names appear twice with different counts; both rows are kept, as the sheet's own
-- total includes them, and flagged.

with source as (
    {{ stem_kpi_sheet_rows('teachers_count') }}
),

cleaned as (
    select
        undated_fy_start_year as fy_start_year,
        {{ stem_kpi_int("row_data ->> 'sno'") }} as row_no,
        {{ stem_kpi_text("row_data ->> 'state'") }} as state,
        {{ stem_kpi_district("row_data ->> 'district'") }} as district,
        {{ stem_kpi_text("row_data ->> 'nameofschool'") }} as school_name,
        {{ stem_kpi_int("row_data ->> 'teacherscountincludinghm'") }} as teachers_including_hm,
        {{ stem_kpi_int("row_data ->> 'nooftargetedteachercount'") }} as targeted_teachers,
        {{ stem_kpi_int("row_data ->> 'assessmentcompletedq2'") }} as teachers_assessed_q2,
        {{ stem_kpi_int("row_data ->> 'assessmentcompletedq3'") }} as teachers_assessed_q3,
        {{ stem_kpi_int("row_data ->> 'assessmentcompletedq4'") }} as teachers_assessed_q4,
        extracted_at
    from source
)

select
    fy_start_year,
    row_no,
    case when state ~* 'tamil' then 'Tamil Nadu' else initcap(state) end as state,
    district,
    school_name,
    {{ stem_kpi_school_key('school_name') }} as school_key,
    teachers_including_hm,
    targeted_teachers,
    teachers_assessed_q2,
    teachers_assessed_q3,
    teachers_assessed_q4,
    count(*) over (partition by fy_start_year, {{ stem_kpi_school_key('school_name') }}) > 1
        as is_school_name_repeated,
    extracted_at
from cleaned
where school_name is not null
