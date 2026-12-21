{{ config(
  materialized='table',
  tags=["mis", "int"]
) }}

-- one row per student per current round: the overall score, with round, student and school details
-- totals for replaced rounds are left out (inner join)
-- school is the student's current school
select
    t.id as total_id,
    t.student_id,
    t.round_id,
    r.round_code,
    r.project_id,
    r.project_name,
    r.academic_year,
    r.grade,
    r.period,
    r.period_label,
    r.period_order,
    t.method as scoring_method,
    t.percentage as overall_percentage,
    t.subjects_marked,
    t.subjects_counted,
    st.gender_band,
    st.current_grade,
    st.current_section,
    st.school_id,
    st.school_name,
    st.school_city,
    st.school_district_key,
    st.school_state_key,
    st.school_donor_id,
    t.tenant_id,
    t.created_at,
    t.updated_at
from {{ ref('mis_assess_totals_stg') }} as t
inner join {{ ref('mis_assess_rounds_int') }} as r
    on t.round_id = r.round_id
left join {{ ref('mis_students_int') }} as st
    on t.student_id = st.student_id
