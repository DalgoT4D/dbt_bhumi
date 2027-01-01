{{ config(
  materialized='table',
  tags=["stem_kpi", "int"]
) }}

-- STEM schools from Kindkart, one row per school that has STEM students or STEM classes.
-- donor and manager names come from stem_kpi_kindkart_names_stg. A school's manager is the
-- manager of the trainer who has the most classes there; schools with no classes yet take the
-- district's main manager. Kindkart's test school is left out.

with stem_project as (
    select id as project_id
    from {{ ref('mis_project_stg') }}
    where lower(name) = 'stem'
),

-- a student can be tagged to several projects; only STEM-tagged students count
stem_students as (
    select
        st.current_school_id as school_id,
        count(*) as students_enrolled,
        count(*) filter (where st.gender_band = 'F') as girls_enrolled,
        count(*) filter (where st.gender_band = 'M') as boys_enrolled
    from {{ ref('mis_student_stg') }} as st
    inner join stem_project as p
        on st.current_academic_record -> 'project_ids' @> to_jsonb(p.project_id)
    where st.current_academic_record ->> 'status' = 'active'
    group by st.current_school_id
),

stem_sessions as (
    select
        se.school_id,
        se.trainer_id,
        se.trainer_current_pm_id as manager_id,
        count(*) as sessions
    from {{ ref('mis_sessions_int') }} as se
    inner join stem_project as p
        on se.project_id = p.project_id
    where se.trainer_id is not null
    group by se.school_id, se.trainer_id, se.trainer_current_pm_id
),

school_manager_sessions as (
    select
        school_id,
        manager_id,
        sum(sessions) as sessions
    from stem_sessions
    where manager_id is not null
    group by school_id, manager_id
),

school_manager as (
    select distinct on (school_id)
        school_id,
        manager_id
    from school_manager_sessions
    order by school_id asc, sessions desc, manager_id asc
),

school_trainers as (
    select
        s.school_id,
        count(distinct s.trainer_id) as trainer_count,
        string_agg(t.full_name, ', ' order by s.sessions desc, t.full_name asc) as trainer_names
    from stem_sessions as s
    inner join {{ ref('mis_trainer_stg') }} as t
        on s.trainer_id = t.id
    group by s.school_id
),

schools as (
    select
        sc.id as school_id,
        sc.name as school_name,
        initcap(sc.status) as school_status,
        sc.donor_id,
        case when sc.city ~* '^poonam' then 'Poonamallee' else sc.city end as city,
        {{ stem_kpi_district('sc.district_key') }} as district,
        initcap(replace(sc.state_key, '_', ' ')) as state,
        array_to_string(sc.grades_covered, ', ') as grades_covered,
        sm.manager_id,
        coalesce(tr.trainer_count, 0) as trainer_count,
        tr.trainer_names,
        coalesce(st.students_enrolled, 0) as students_enrolled,
        coalesce(st.girls_enrolled, 0) as girls_enrolled,
        coalesce(st.boys_enrolled, 0) as boys_enrolled
    from {{ ref('mis_school_stg') }} as sc
    left join stem_students as st
        on sc.id = st.school_id
    left join school_manager as sm
        on sc.id = sm.school_id
    left join school_trainers as tr
        on sc.id = tr.school_id
    where
        sc.name !~* '\mtest\M'
        and (st.school_id is not null or tr.school_id is not null)
)

select
    s.school_id,
    s.school_name,
    s.school_status,
    s.donor_id,
    case
        when s.donor_id is null then 'Not recorded'
        else coalesce(dn.display_name, 'Name missing in Kindkart')
    end as donor,
    s.city,
    s.district,
    s.state,
    s.grades_covered,
    coalesce(mn.display_name, dm.manager, 'Not recorded') as manager,
    s.trainer_count,
    s.trainer_names,
    s.students_enrolled,
    s.girls_enrolled,
    s.boys_enrolled
from schools as s
left join {{ ref('stem_kpi_kindkart_names_stg') }} as dn
    on s.donor_id = dn.kindkart_id and dn.entity_type = 'donor'
left join {{ ref('stem_kpi_kindkart_names_stg') }} as mn
    on s.manager_id = mn.kindkart_id and mn.entity_type = 'manager'
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on s.district = dm.district
