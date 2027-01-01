{{ config(
  materialized='table',
  tags=["stem_kpi", "int"]
) }}

-- STEM classes from Kindkart, one row per session, with readable donor, manager and place names
-- and one clear outcome. Sessions at Kindkart's test school are left out.
--
-- Conducted = marked completed, OR attendance was recorded and the session was not cancelled.
-- Attendance is needed because trainers often take it without closing the session: on 2027-01-01
-- about 1,700 held classes still had status "scheduled".
--
-- Planned = every dated session, cancelled ones included, because they were on the plan.
-- is_counted picks the sessions the KPIs use. Left out are:
--   - repeat entries of one slot (same school, trainer, date, start time, grade and division);
--     the conducted entry is kept if there is one
--   - sessions with no date
--   - sessions before the Kindkart go-live date, which were back-filled without attendance
--   - sessions still in the future

with today as (
    select (now() at time zone 'Asia/Kolkata')::date as as_of_date
),

sessions as (
    select
        se.*,
        t.as_of_date,
        se.session_status <> 'cancelled' and (se.session_status = 'completed' or se.is_attendance_taken)
            as is_conducted
    from {{ ref('mis_sessions_int') }} as se
    cross join today as t
    where lower(se.project_name) = 'stem'
),

ranked as (
    select
        *,
        row_number() over (
            partition by
                school_id, trainer_id, scheduled_date, scheduled_start_time, planned_grades, planned_divisions
            order by is_conducted desc, students_marked desc, (session_status <> 'cancelled') desc, session_id asc
        ) as slot_rank
    from sessions
)

select
    r.session_id,
    r.scheduled_date as session_date,
    r.session_status as kindkart_status,
    case
        when r.scheduled_date is null then 'No date'
        when r.is_conducted then 'Conducted'
        when r.session_status = 'cancelled' then 'Cancelled'
        when r.scheduled_date > r.as_of_date then 'Upcoming'
        else 'Not conducted / not updated'
    end as session_outcome,
    r.is_conducted,
    r.is_conducted and r.session_status = 'scheduled' as is_status_not_updated,
    r.scheduled_date is not null and r.slot_rank > 1 as is_duplicate_slot,
    coalesce(
        r.slot_rank = 1
        and r.scheduled_date between '{{ var("stem_kpi_kindkart_go_live") }}'::date and r.as_of_date,
        false
    ) as is_counted,
    array_to_string(r.planned_grades, ', ') as grade,
    r.topic_name,
    r.school_id,
    sc.school_name,
    sc.donor,
    sc.city,
    sc.district,
    sc.state,
    coalesce(mn.display_name, sc.manager) as manager,
    r.trainer_id,
    r.trainer_name,
    r.students_marked,
    r.students_present,
    r.students_absent
from ranked as r
-- inner join leaves out the test school
inner join {{ ref('stem_kpi_schools_int') }} as sc
    on r.school_id = sc.school_id
left join {{ ref('stem_kpi_kindkart_names_stg') }} as mn
    on r.trainer_current_pm_id = mn.kindkart_id and mn.entity_type = 'manager'
