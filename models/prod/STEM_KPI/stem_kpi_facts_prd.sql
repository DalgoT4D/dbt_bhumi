{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Every STEM KPI as one long list of facts: what happened, when, and for which donor, district,
-- manager and trainer. The scorecard is calculated from this table alone.
-- TO MOVE A KPI FROM A GOOGLE SHEET TO KINDKART, change only that KPI's block here.
--
-- how each kind of KPI uses the columns (see aggregation in stem_kpi_scorecard_prd)
--   distinct    count(distinct entity_key)
--   sum         sum(value)
--   ratio       sum(value) / sum(denominator)
--   cumulative  sum(value) from the start up to the end of the period
-- snapshot KPIs come from lists that carry no dates. They are dated today when the list is for the
-- current financial year, otherwise 31 March of the year they belong to.

with today as (
    select
        (now() at time zone 'Asia/Kolkata')::date as as_of_date,
        {{ financial_year_start_year("(now() at time zone 'Asia/Kolkata')") }} as current_fy
),

-- KINDKART: classes -----------------------------------------------------------------------------
class_facts as (
    select
        k.kpi_id,
        s.session_date as metric_date,
        k.entity_key,
        k.fact_value,
        k.denominator,
        s.donor,
        s.district,
        s.manager,
        s.trainer_name
    from {{ ref('stem_kpi_sessions_prd') }} as s
    cross join
        lateral (
        -- noqa: disable=LT02
        values
            ('STEM_SCHOOLS', s.school_id, null::numeric, null::numeric),
            ('STEM_CITIES', s.city, null, null),
            ('STEM_TRAINERS', s.trainer_id, null, null),
            ('SCHOOLS_REACHED', case when s.conducted_count = 1 then s.school_id end, null, null),
            ('CLASSES_PLANNED', null, 1, null),
            ('CLASSES_CONDUCTED', null, s.conducted_count, null),
            ('CLASSES_CONDUCTED_PCT', null, s.conducted_count, 1),
            ('ATTENDANCE_RATE', null, s.students_present, s.students_marked)
        ) as k (kpi_id, entity_key, fact_value, denominator)
        -- noqa: enable=LT02
    where s.is_counted
),

-- KINDKART: students present in at least one counted class, once per month -------------------------
students_reached as (
    select distinct
        'STUDENTS_REACHED' as kpi_id,
        s.month_start_date as metric_date,
        a.student_id as entity_key,
        null::numeric as fact_value,
        null::numeric as denominator,
        s.donor,
        s.district,
        s.manager,
        s.trainer_name
    from {{ ref('mis_attendance_int') }} as a
    inner join {{ ref('stem_kpi_sessions_prd') }} as s
        on a.session_id = s.session_id
    where
        s.is_counted
        and a.is_present = 1
),

-- KINDKART: active STEM students by the day they were registered ------------------------------------
students_enrolled as (
    select
        'STUDENTS_ENROLLED' as kpi_id,
        (st.created_at at time zone 'Asia/Kolkata')::date as metric_date,
        null::text as entity_key,
        count(*)::numeric as fact_value,
        null::numeric as denominator,
        sc.donor,
        sc.district,
        sc.manager,
        null::text as trainer_name
    from {{ ref('mis_student_stg') }} as st
    inner join {{ ref('mis_project_stg') }} as p
        on
            lower(p.name) = 'stem'
            and st.current_academic_record -> 'project_ids' @> to_jsonb(p.id)
    inner join {{ ref('stem_kpi_schools_int') }} as sc
        on st.current_school_id = sc.school_id
    where st.current_academic_record ->> 'status' = 'active'
    group by (st.created_at at time zone 'Asia/Kolkata')::date, sc.donor, sc.district, sc.manager
),

-- KINDKART: average overall score in each year's latest assessment round --------------------------
latest_round as (
    select
        fy_start_year,
        max(assessment_period_order) as assessment_period_order
    from {{ ref('stem_kpi_student_learning_prd') }}
    group by fy_start_year
),

learning as (
    select
        'STUDENT_LEARNING_LEVEL' as kpi_id,
        case when l.fy_start_year = t.current_fy then t.as_of_date else make_date(l.fy_start_year + 1, 3, 31) end
            as metric_date,
        null::text as entity_key,
        l.avg_score_pct / 100 * l.students_assessed as fact_value,
        l.students_assessed::numeric as denominator,
        l.donor,
        l.district,
        l.manager,
        null::text as trainer_name
    from {{ ref('stem_kpi_student_learning_prd') }} as l
    inner join latest_round as r
        on l.fy_start_year = r.fy_start_year and l.assessment_period_order = r.assessment_period_order
    cross join today as t
    where l.subject_name = 'Overall'
),

-- GOOGLE SHEET: STEM club tracker ------------------------------------------------------------------
club_activities as (
    select
        k.kpi_id,
        a.activity_date as metric_date,
        k.entity_key,
        k.fact_value,
        null::numeric as denominator,
        a.donor,
        a.district,
        a.manager,
        a.trainer_name
    from {{ ref('stem_kpi_club_activities_prd') }} as a
    cross join
        lateral (
            values ('ACTIVE_STEM_CLUBS', a.school_key, null::numeric), ('CLUB_ACTIVITIES', null, 1)
        ) as k (kpi_id, entity_key, fact_value)
    where a.is_completed
),

clubs as (
    select
        'STEM_CLUBS_REGISTERED' as kpi_id,
        case
            when c.sheet_fy_start_year = t.current_fy then t.as_of_date
            else make_date(c.sheet_fy_start_year + 1, 3, 31)
        end as metric_date,
        null::text as entity_key,
        1::numeric as fact_value,
        null::numeric as denominator,
        coalesce(c.donor, 'Not recorded') as donor,
        coalesce(c.district, 'Not recorded') as district,
        coalesce(c.manager, 'Not recorded') as manager,
        coalesce(tr.trainer_name, initcap(c.trainer_name_raw), 'Not recorded') as trainer_name
    from {{ ref('stem_kpi_clubs_stg') }} as c
    cross join today as t
    left join {{ ref('stem_kpi_trainer_names_int') }} as n
        on c.trainer_key = n.trainer_key
    left join {{ ref('stem_kpi_trainers_int') }} as tr
        on n.trainer_id = tr.trainer_id
),

-- GOOGLE SHEET: teachers count ---------------------------------------------------------------------
teachers as (
    select
        k.kpi_id,
        case when tc.fy_start_year = t.current_fy then t.as_of_date else make_date(tc.fy_start_year + 1, 3, 31) end
            as metric_date,
        null::text as entity_key,
        k.fact_value,
        null::numeric as denominator,
        null::text as donor,
        tc.district,
        tc.manager,
        null::text as trainer_name
    from {{ ref('stem_kpi_teachers_prd') }} as tc
    cross join today as t
    -- noqa: disable=LT02
    cross join lateral (
        values
            ('TEACHERS', tc.teachers_including_hm::numeric), ('TARGETED_TEACHERS', tc.targeted_teachers::numeric)
    ) as k (kpi_id, fact_value)
    -- noqa: enable=LT02
    where k.fact_value is not null
),

-- GOOGLE SHEET: teacher champions ------------------------------------------------------------------
champions as (
    select
        'TEACHER_CHAMPIONS_PCT' as kpi_id,
        case when c.fy_start_year = t.current_fy then t.as_of_date else make_date(c.fy_start_year + 1, 3, 31) end
            as metric_date,
        null::text as entity_key,
        c.champion_count::numeric as fact_value,
        1::numeric as denominator,
        c.donor,
        c.district,
        c.manager,
        null::text as trainer_name
    from {{ ref('stem_kpi_teacher_champions_prd') }} as c
    cross join today as t
    where c.champion_level is not null
),

-- GOOGLE SHEET: trainer competency (active trainers with a rating) -------------------------------------
trainer_ratings as (
    select
        k.kpi_id,
        case when c.fy_start_year = t.current_fy then t.as_of_date else make_date(c.fy_start_year + 1, 3, 31) end
            as metric_date,
        null::text as entity_key,
        k.fact_value,
        k.denominator,
        coalesce(c.donor, 'Not recorded') as donor,
        coalesce(c.district, 'Not recorded') as district,
        coalesce(c.manager, 'Not recorded') as manager,
        coalesce(tr.trainer_name, c.trainer_name) as trainer_name
    from {{ ref('stem_kpi_tcm_stg') }} as c
    cross join today as t
    left join {{ ref('stem_kpi_trainer_names_int') }} as n
        on c.trainer_key = n.trainer_key
    left join {{ ref('stem_kpi_trainers_int') }} as tr
        on n.trainer_id = tr.trainer_id
    -- noqa: disable=LT02
    cross join lateral (
        values
            ('TRAINERS_LEVEL_3', c.is_level_3_plus::integer::numeric, null::numeric),
            ('TRAINER_AVG_RATING', c.consolidated_rating, 1)
    ) as k (kpi_id, fact_value, denominator)
    -- noqa: enable=LT02
    where
        c.trainer_status = 'Active'
        and c.consolidated_rating is not null
),

-- GOOGLE SHEET: teacher-led classes ------------------------------------------------------------------
teacher_classes as (
    select
        'TEACHER_LED_CLASSES' as kpi_id,
        class_date as metric_date,
        null::text as entity_key,
        class_count::numeric as fact_value,
        null::numeric as denominator,
        donor,
        district,
        manager,
        trainer_name
    from {{ ref('stem_kpi_teacher_classes_prd') }}
),

-- GOOGLE SHEET: advanced STEM exposure ----------------------------------------------------------------
adv_exposure as (
    select
        'ADV_STEM_CHILDREN' as kpi_id,
        event_date as metric_date,
        null::text as entity_key,
        children_attended::numeric as fact_value,
        null::numeric as denominator,
        donor,
        district,
        manager,
        null::text as trainer_name
    from {{ ref('stem_kpi_adv_exposure_prd') }}
),

-- GOOGLE SHEET: volunteers ---------------------------------------------------------------------------
volunteers as (
    select
        k.kpi_id,
        v.engagement_month as metric_date,
        null::text as entity_key,
        k.fact_value,
        null::numeric as denominator,
        null::text as donor,
        v.district,
        v.manager,
        null::text as trainer_name
    from {{ ref('stem_kpi_volunteers_prd') }} as v
    cross join lateral (
        values ('VOLUNTEERS', v.volunteers_engaged::numeric), ('VOLUNTEER_HOURS', v.total_hours)
    ) as k (kpi_id, fact_value)
),

-- GOOGLE SHEET: scholarships -------------------------------------------------------------------------
scholarships as (
    select
        'SCHOLARSHIP_STUDENTS' as kpi_id,
        case when s.fy_start_year = t.current_fy then t.as_of_date else make_date(s.fy_start_year + 1, 3, 31) end
            as metric_date,
        null::text as entity_key,
        s.student_count::numeric as fact_value,
        null::numeric as denominator,
        s.donor,
        s.district,
        s.manager,
        s.trainer_name
    from {{ ref('stem_kpi_scholarships_prd') }} as s
    cross join today as t
),

all_facts as (
    select * from class_facts
    where entity_key is not null or fact_value is not null
    union all
    select * from students_reached
    union all
    select * from students_enrolled
    union all
    select * from learning
    union all
    select * from club_activities
    union all
    select * from clubs
    union all
    select * from teachers
    union all
    select * from champions
    union all
    select * from trainer_ratings
    union all
    select * from teacher_classes
    union all
    select * from adv_exposure
    union all
    select * from volunteers
    union all
    select * from scholarships
)

select
    f.kpi_id,
    f.metric_date,
    cal.fy_label,
    cal.fy_quarter,
    cal.fy_quarter_label,
    cal.month_start_date,
    cal.month_label,
    f.entity_key,
    f.fact_value,
    f.denominator,
    f.donor,
    f.district,
    f.manager,
    f.trainer_name
from all_facts as f
left join {{ ref('marcomms_calendar_int') }} as cal
    on f.metric_date = cal.calendar_date
