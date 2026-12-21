{{ config(
  materialized='table',
  tags=["mis", "int"]
) }}

-- one row per live attendance record (student x session), with the session's project, topic, school and trainer
-- school is where the session was held, not the student's current school
select
    atd.id as attendance_id,
    atd.student_id,
    atd.session_id,
    atd.status as attendance_status,
    -- 1 = present, 0 = absent; avg(is_present) gives the attendance rate
    case atd.status
        when 'present' then 1
        when 'absent' then 0
    end as is_present,
    atd.grade,
    atd.section,
    st.gender_band,
    atd.recorded_at,
    se.session_status,
    se.scheduled_date,
    se.scheduled_month,
    se.academic_year,
    se.project_id,
    se.project_name,
    se.topic_id,
    se.topic_name,
    se.school_id,
    se.school_name,
    se.school_city,
    se.school_district_key,
    se.school_state_key,
    se.school_donor_id,
    se.trainer_id,
    se.trainer_name,
    atd.tenant_id,
    atd.created_at,
    atd.updated_at
from {{ ref('mis_attendance_stg') }} as atd
left join {{ ref('mis_sessions_int') }} as se
    on atd.session_id = se.session_id
left join {{ ref('mis_student_stg') }} as st
    on atd.student_id = st.id
where atd.deleted_at is null
