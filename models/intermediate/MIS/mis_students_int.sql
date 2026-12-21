{{ config(
  materialized='table',
  tags=["mis", "int"]
) }}

-- one row per student, with the school they currently attend
select
    st.id as student_id,
    concat_ws(' ', st.first_name, st.last_name) as student_name,
    st.first_name,
    st.last_name,
    st.gender_band,
    st.current_grade,
    st.current_section,
    st.current_school_id as school_id,
    sc.name as school_name,
    sc.status as school_status,
    sc.city as school_city,
    sc.district_key as school_district_key,
    sc.state_key as school_state_key,
    sc.donor_id as school_donor_id,
    st.tenant_id,
    st.created_at,
    st.updated_at
from {{ ref('mis_student_stg') }} as st
left join {{ ref('mis_school_stg') }} as sc
    on st.current_school_id = sc.id
