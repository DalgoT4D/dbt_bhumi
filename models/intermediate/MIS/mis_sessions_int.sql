{{ config(
  materialized='table',
  tags=["mis", "int"]
) }}

-- attendance counts per session; soft-deleted attendance records are left out
with attendance as (
    select
        session_id,
        count(distinct student_id) as students_marked,
        count(distinct student_id) filter (where status = 'present') as students_present,
        count(distinct student_id) filter (where status = 'absent') as students_absent
    from {{ ref('mis_attendance_stg') }}
    where deleted_at is null
    group by session_id
)

-- one row per session, with its project, topic, school, trainer and attendance counts
select
    se.id as session_id,
    se.status as session_status,
    se.scheduled_date,
    date_trunc('month', se.scheduled_date)::date as scheduled_month,
    -- academic year runs April to March, written "YYYY-YY" like assessment rounds (Nov 2026 -> "2026-27")
    to_char(se.scheduled_date - interval '3 months', 'YYYY')
    || '-'
    || to_char(se.scheduled_date + interval '9 months', 'YY') as academic_year,
    se.scheduled_start_time,
    se.scheduled_end_time,
    se.planned_grades,
    se.planned_divisions,
    se.project_id,
    pr.name as project_name,
    se.topic_id,
    tp.name as topic_name,
    se.school_id,
    sc.name as school_name,
    sc.city as school_city,
    sc.district_key as school_district_key,
    sc.state_key as school_state_key,
    sc.donor_id as school_donor_id,
    se.trainer_id,
    tr.full_name as trainer_name,
    tr.current_pm_id as trainer_current_pm_id,
    att.session_id is not null as is_attendance_taken,
    coalesce(att.students_marked, 0) as students_marked,
    coalesce(att.students_present, 0) as students_present,
    coalesce(att.students_absent, 0) as students_absent,
    -- for a group of sessions, use sum(students_present) / sum(students_marked) rather than averaging this
    round(100.0 * att.students_present / nullif(att.students_marked, 0), 2) as attendance_percentage,
    se.tenant_id,
    se.created_at,
    se.updated_at
from {{ ref('mis_session_stg') }} as se
left join {{ ref('mis_project_stg') }} as pr
    on se.project_id = pr.id
-- topics are joined even when soft-deleted, so past sessions keep their topic name
left join {{ ref('mis_topic_stg') }} as tp
    on se.topic_id = tp.id
left join {{ ref('mis_school_stg') }} as sc
    on se.school_id = sc.id
left join {{ ref('mis_trainer_stg') }} as tr
    on se.trainer_id = tr.id
left join attendance as att
    on se.id = att.session_id
