{{ config(
  materialized='table',
  tags=["mis", "int"]
) }}

-- one row per student per subject per current round, with round, subject, student and school details
-- marks whose assessment subject or round was replaced are left out (inner join)
-- school is the student's current school
select
    m.id as mark_id,
    m.student_id,
    asub.round_id,
    asub.round_code,
    asub.project_id,
    asub.project_name,
    asub.academic_year,
    asub.grade,
    asub.period,
    asub.period_label,
    asub.period_order,
    m.assessment_subject_id,
    asub.subject_id,
    asub.subject_key,
    asub.subject_name,
    asub.subject_group_name,
    asub.subject_full_name,
    asub.subject_display_order,
    asub.assessment_type,
    asub.include_in_overall,
    asub.is_active as is_subject_active,
    m.marks_obtained,
    coalesce(m.max_marks, asub.max_marks) as max_marks,
    -- worked out from marks when the source leaves it empty
    coalesce(
        m.percentage,
        round(100.0 * m.marks_obtained / nullif(coalesce(m.max_marks, asub.max_marks), 0), 2)
    ) as percentage,
    m.level,
    m.assessed_grade_level,
    m.relative_score_key,
    m.relative_score_label,
    st.gender_band,
    st.current_grade,
    st.current_section,
    st.school_id,
    st.school_name,
    st.school_city,
    st.school_district_key,
    st.school_state_key,
    st.school_donor_id,
    m.tenant_id,
    m.created_at,
    m.updated_at
from {{ ref('mis_assess_marks_stg') }} as m
inner join {{ ref('mis_assess_subjects_int') }} as asub
    on m.assessment_subject_id = asub.assessment_subject_id
left join {{ ref('mis_students_int') }} as st
    on m.student_id = st.student_id
