{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Scholarship students (sheet "No of Scholarship Students Details"), one row per student.
-- a standing list with no award date, so it counts for the year the sheet is registered under.
-- children's names, parents' names, addresses and phone numbers are left out; student_key tells
-- students apart without naming them.

with source as (
    {{ stem_kpi_sheet_rows('scholarships') }}
),

cleaned as (
    select
        undated_fy_start_year as fy_start_year,
        {{ stem_kpi_text("row_data ->> 'studentname'") }} as student_name,
        {{ stem_kpi_donor("row_data ->> 'donor'") }} as donor,
        {{ stem_kpi_district("row_data ->> 'district'") }} as district,
        {{ stem_kpi_text("row_data ->> 'schoolname'") }} as school_name,
        {{ stem_kpi_text("row_data ->> 'trainername'") }} as trainer_name_raw,
        {{ stem_kpi_trainer_key("row_data ->> 'trainername'") }} as trainer_key,
        {{ stem_kpi_int("row_data ->> 'currentgrade'") }} as current_grade,
        {{ stem_kpi_num("row_data ->> 'acedamicmarks'") }} as academic_marks,
        {{ stem_kpi_text("row_data ->> 'gradecollegeforwhichscholarshipawarded'") }} as awarded_for,
        {{ stem_kpi_num("replace(row_data ->> 'scholarshipamount', ',', '')") }} as scholarship_amount,
        extracted_at
    from source
)

select
    fy_start_year,
    md5(lower(student_name) || '|' || coalesce({{ stem_kpi_school_key('school_name') }}, '')) as student_key,
    donor,
    district,
    school_name,
    trainer_name_raw,
    trainer_key,
    current_grade,
    academic_marks,
    awarded_for,
    scholarship_amount,
    extracted_at
from cleaned
where student_name is not null
