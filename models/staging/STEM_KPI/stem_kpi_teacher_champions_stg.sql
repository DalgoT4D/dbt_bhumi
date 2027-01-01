{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Teacher champion scores (sheet "STEM-Teacher Champions"), one row per teacher scored.
-- seven rubrics of 1-5 give a total of 7-35 and a level: 1 Not Yet Ready, 2 Need Support,
-- 3 Emerging Champion, 4 Strong Potential, 5 Outstanding Champion. Champion = Level 3 or above.
-- year and quarter come from a "Scoring Period" column (e.g. "Q3 2026-27") when the sheet has
-- one; the 2026-27 sheet does not, so its rows take the year set in stem_kpi_sheet_registry().
-- contact numbers are left out.

with source as (
    {{ stem_kpi_sheet_rows('teacher_champions') }}
),

cleaned as (
    select
        undated_fy_start_year,
        {{ stem_kpi_int("row_data ->> 'sno'") }} as row_no,
        {{ stem_kpi_donor("row_data ->> 'donor'") }} as donor,
        {{ stem_kpi_district("row_data ->> 'district'") }} as district,
        {{ stem_kpi_text("row_data ->> 'nameoftheschool'") }} as school_name,
        {{ stem_kpi_text("row_data ->> 'nameoftheteacher'") }} as teacher_name,
        {{ stem_kpi_text("row_data ->> 'subjecthandled'") }} as subject_handled,
        {{ stem_kpi_text("row_data ->> 'teacheridentifiesas'") }} as champion_category,
        substring(row_data ->> 'level' from '[1-5]')::integer as champion_level,
        {{ stem_kpi_int("row_data ->> 'totalmark'") }} as total_score,
        {{ stem_kpi_int("row_data ->> '1facilitationlessonintegration'") }} as score_facilitation,
        {{ stem_kpi_int("row_data ->> '2studentengagementmentorship'") }} as score_student_engagement,
        {{ stem_kpi_int("row_data ->> '3resourcelabownership'") }} as score_lab_ownership,
        {{ stem_kpi_int("row_data ->> '4innovationcontextualization'") }} as score_innovation,
        {{ stem_kpi_int("row_data ->> '5trainingparticipationknowledgesharing'") }} as score_training_participation,
        {{ stem_kpi_int("row_data ->> '6leadershipinitiative'") }} as score_leadership,
        {{ stem_kpi_int("row_data ->> '7documentationsustainabilitymindset'") }} as score_documentation,
        row_data ->> 'scoringperiod' as scoring_period,
        extracted_at
    from source
)

select
    coalesce(
        substring(scoring_period from '(20\d{2})\s*-\s*\d{2}')::integer,
        undated_fy_start_year
    ) as fy_start_year,
    substring(scoring_period from '[Qq]\s*([1-4])')::integer as fy_quarter_no,
    row_no,
    donor,
    district,
    school_name,
    {{ stem_kpi_school_key('school_name') }} as school_key,
    teacher_name,
    subject_handled,
    champion_level,
    champion_category,
    champion_level >= 3 as is_champion,
    total_score,
    score_facilitation,
    score_student_engagement,
    score_lab_ownership,
    score_innovation,
    score_training_participation,
    score_leadership,
    score_documentation,
    extracted_at
from cleaned
where teacher_name is not null
