{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- STEM KPI scorecard for leadership: one row per KPI, per started month, FY quarter and financial
-- year, per slice. Periods start in April of the first reported year (stem_kpi_first_fy).
--
-- ALWAYS FILTER slice_type TO ONE VALUE. 'Overall' is the whole programme; 'Donor', 'District',
-- 'Manager' and 'Trainer' repeat the same activity cut a different way, so adding slices together
-- double counts. Counts of schools, students and trainers also must not be added across months:
-- use the Quarter or Financial Year row, which counts each of them once.
--
-- NULL is not zero. actual_value is NULL when the source has nothing for the period, and
-- data_status says why:
--   Complete             the source covers the whole period
--   Period in progress   the period is not over yet
--   Partial data         the source covers part of a finished period
--   Pilot data only      assessments cover under 5% of enrolled students - not a programme result
--   No data for period   the source had not started, or has no entries up to this period yet
--   Awaiting sheet data  the sheet holds nothing for this financial year
-- changes and trends are given only between two Complete periods.
-- snapshot KPIs (undated lists) have rows only for the periods that contain their date. When the
-- newest list belongs to an earlier year, its figure is in latest_available_value, never in
-- actual_value.

with as_of as (
    select (now() at time zone 'Asia/Kolkata')::date as as_of_date
),

kpis as (
    select *
    from (
        -- noqa: disable=LT02
        values
            ('STEM_SCHOOLS', 'Number of Schools', 'Reach', true, 1, 'kindkart_classes', 'distinct', false, 'count',
             'Schools with at least one STEM class planned in the period.'),
            ('STUDENTS_ENROLLED', 'No of Students', 'Reach', true, 2, 'kindkart_students', 'cumulative', false, 'count',
             'Active STEM students registered on Kindkart by the end of the period.'),
            ('STEM_CITIES', 'No of Cities', 'Reach', true, 3, 'kindkart_classes', 'distinct', false, 'count',
             'Cities with at least one STEM class planned in the period.'),
            ('STEM_TRAINERS', 'No of Trainers', 'Trainers', true, 4, 'kindkart_classes', 'distinct', false, 'count',
             'Trainers with at least one STEM class planned in the period.'),
            ('CLASSES_CONDUCTED_PCT', 'Classes Conducted vs Planned', 'Delivery', true, 5, 'kindkart_classes', 'ratio', false, 'percent',
             'Classes held as a % of classes planned. Held = marked completed, or attendance was taken. Cancelled classes stay in the plan.'),
            ('TEACHERS', 'Number of Teachers', 'Teachers', true, 6, 'teachers_count', 'sum', true, 'count',
             'Teachers in STEM schools including the head, from the current teacher count sheet.'),
            ('ACTIVE_STEM_CLUBS', 'No of STEM Clubs - Active', 'Clubs', true, 7, 'club_activities', 'distinct', false, 'count',
             'School clubs that completed at least one activity in the period.'),
            ('ADV_STEM_CHILDREN', 'Children with Advanced STEM Exposure', 'Clubs', true, 8, 'adv_exposure', 'sum', false, 'count',
             'Children attending advanced STEM exposure events. Head count per event, so a child at two events counts twice.'),
            ('VOLUNTEERS', 'Number of Volunteers', 'Volunteering', true, 9, 'volunteers', 'sum', false, 'count',
             'Interns and volunteers engaged in the period.'),
            ('VOLUNTEER_HOURS', 'Volunteering Hours', 'Volunteering', true, 10, 'volunteers', 'sum', false, 'hours',
             'Hours given by interns and volunteers in the period.'),
            ('TEACHER_LED_CLASSES', 'Classes Taken by Teachers using STEM Lab', 'Teachers', true, 11, 'teacher_led_classes', 'sum', false, 'count',
             'Classes school teachers ran themselves with the STEM lab or kit.'),
            ('TEACHER_CHAMPIONS_PCT', '% of Teacher Champions', 'Teachers', true, 12, 'teacher_champions', 'ratio', true, 'percent',
             'Scored teachers at Level 3 or above on the teacher champion rubric, as a % of teachers scored.'),
            ('STUDENT_LEARNING_LEVEL', 'Student Learning Level', 'Learning', true, 13, 'kindkart_assessments', 'ratio', true, 'percent',
             'Average overall score in the latest STEM assessment round of the year.'),
            ('SCHOLARSHIP_STUDENTS', 'No. of Scholarship Students', 'Learning', true, 14, 'scholarships', 'sum', true, 'count',
             'Students awarded a scholarship.'),
            ('CLUB_ACTIVITIES', 'Activities / Events done by STEM Clubs', 'Clubs', true, 15, 'club_activities', 'sum', false, 'count',
             'Club activities marked completed in the period.'),
            ('TRAINERS_LEVEL_3', 'Trainers at Level 3 or above (TCM)', 'Trainers', true, 16, 'tcm', 'sum', true, 'count',
             'Active trainers whose consolidated competency rating is 3.0 or higher.'),
            ('CLASSES_PLANNED', 'Classes Planned', 'Delivery', false, 17, 'kindkart_classes', 'sum', false, 'count',
             'STEM classes on the Kindkart plan for the period up to today, repeats removed, cancelled classes included.'),
            ('CLASSES_CONDUCTED', 'Classes Conducted', 'Delivery', false, 18, 'kindkart_classes', 'sum', false, 'count',
             'STEM classes held: marked completed, or attendance was taken.'),
            ('SCHOOLS_REACHED', 'Schools with Classes Held', 'Reach', false, 19, 'kindkart_classes', 'distinct', false, 'count',
             'Schools where at least one STEM class was held in the period.'),
            ('STUDENTS_REACHED', 'Students Attending Classes', 'Reach', false, 20, 'kindkart_classes', 'distinct', false, 'count',
             'Different students present in at least one STEM class in the period.'),
            ('ATTENDANCE_RATE', 'Student Attendance Rate', 'Delivery', false, 21, 'kindkart_classes', 'ratio', false, 'percent',
             'Students present as a % of students marked, across all classes in the period.'),
            ('TARGETED_TEACHERS', 'Targeted Teachers', 'Teachers', false, 22, 'teachers_count', 'sum', true, 'count',
             'Teachers the programme aims to train, from the current teacher count sheet.'),
            ('STEM_CLUBS_REGISTERED', 'STEM Clubs Set Up', 'Clubs', false, 23, 'clubs', 'sum', true, 'count',
             'School STEM clubs on the club list.'),
            ('TRAINER_AVG_RATING', 'Average Trainer Competency Rating', 'Trainers', false, 24, 'tcm', 'ratio', true, 'rating',
             'Average consolidated competency rating of active trainers, on a 1 to 5 scale.')
    ) as k (
        kpi_id, kpi_name, kpi_group, is_core_kpi, display_order, source_key, aggregation, is_snapshot, unit,
        kpi_definition
    )
    -- noqa: enable=LT02
),

calendar as (
    select *
    from {{ ref('marcomms_calendar_int') }}
    where fy_start_year >= {{ var('stem_kpi_first_fy') }}
),

periods as (
    select distinct
        p.period_type,
        p.period_type_order,
        p.period_start,
        p.period_end,
        p.period_label,
        c.fy_label,
        c.fy_start_year,
        p.fy_quarter
    from calendar as c
    cross join as_of as a
    cross join
        lateral (
        -- noqa: disable=LT02
        values
            ('Month', 1, c.month_start_date, c.month_end_date, c.month_label, c.fy_quarter),
            ('Quarter', 2, c.quarter_start_date, c.quarter_end_date, c.fy_quarter_label, c.fy_quarter),
            ('Financial Year', 3, c.fy_start_date, c.fy_end_date, c.fy_label, null)
        ) as p (period_type, period_type_order, period_start, period_end, period_label, fy_quarter)
        -- noqa: enable=LT02
    where p.period_start <= a.as_of_date
),

facts as (
    select
        f.kpi_id,
        f.metric_date,
        f.entity_key,
        f.fact_value,
        f.denominator,
        s.slice_type,
        s.slice_value
    from {{ ref('stem_kpi_facts_prd') }} as f
    -- noqa: disable=LT02
    cross join lateral (
        values
            ('Overall', 'All'), ('Donor', f.donor), ('District', f.district), ('Manager', f.manager),
            ('Trainer', f.trainer_name)
    ) as s (slice_type, slice_value)
    -- noqa: enable=LT02
    where s.slice_value is not null
),

-- distinct, sum and ratio KPIs, per period
period_totals as (
    select
        f.kpi_id,
        f.slice_type,
        f.slice_value,
        p.period_type,
        p.period_start,
        count(distinct f.entity_key)::numeric as distinct_count,
        sum(f.fact_value) as value_sum,
        sum(f.denominator) as denominator_sum
    from facts as f
    inner join calendar as c
        on f.metric_date = c.calendar_date
    -- noqa: disable=LT02
    cross join lateral (
        values
            ('Month', c.month_start_date), ('Quarter', c.quarter_start_date), ('Financial Year', c.fy_start_date)
    ) as p (period_type, period_start)
    -- noqa: enable=LT02
    group by f.kpi_id, f.slice_type, f.slice_value, p.period_type, p.period_start
),

-- running totals up to the end of each period
cumulative_totals as (
    select
        f.kpi_id,
        f.slice_type,
        f.slice_value,
        p.period_type,
        p.period_start,
        sum(f.fact_value) as value_sum
    from facts as f
    inner join kpis as k
        on f.kpi_id = k.kpi_id and k.aggregation = 'cumulative'
    inner join periods as p
        on f.metric_date <= p.period_end
    group by f.kpi_id, f.slice_type, f.slice_value, p.period_type, p.period_start
),

snapshots as (
    select
        f.kpi_id,
        f.slice_type,
        f.slice_value,
        f.metric_date,
        k.aggregation,
        k.unit,
        sum(f.fact_value) as value_sum,
        sum(f.denominator) as denominator_sum
    from facts as f
    inner join kpis as k
        on f.kpi_id = k.kpi_id and k.is_snapshot
    group by f.kpi_id, f.slice_type, f.slice_value, f.metric_date, k.aggregation, k.unit
),

-- newest list for each snapshot KPI, whatever year it belongs to
latest_snapshot as (
    select distinct on (x.kpi_id, x.slice_type, x.slice_value)
        x.*,
        {{ financial_year_start_year('x.metric_date') }} as snapshot_fy
    from snapshots as x
    order by x.kpi_id asc, x.slice_type asc, x.slice_value asc, x.metric_date desc
),

reporting_window as (
    select min(calendar_date) as window_start
    from calendar
),

-- the dates each KPI's source can speak for. Kindkart counts from go-live to its last sync. A
-- sheet counts from its first to its last month with an entry: a later month with nothing in it
-- usually means the sheet is behind, so it is shown as missing, not as 0.
coverage as (
    select
        k.kpi_id,
        h.source_name,
        h.source_system,
        h.source_status,
        h.action_needed,
        case
            when h.source_system = 'Kindkart' and not k.is_snapshot then '{{ var("stem_kpi_kindkart_go_live") }}'::date
            when k.is_snapshot then null
            else date_trunc('month', min(f.metric_date) filter (where f.metric_date >= w.window_start))::date
        end as coverage_start,
        case
            when h.source_system = 'Kindkart' and not k.is_snapshot then h.last_synced_at_ist::date
            when k.is_snapshot then null
            else
                least(
                    (date_trunc('month', max(f.metric_date)) + interval '1 month - 1 day')::date,
                    h.last_synced_at_ist::date
                )
        end as coverage_end
    from kpis as k
    inner join {{ ref('stem_kpi_source_health_prd') }} as h
        on k.source_key = h.source_key
    cross join reporting_window as w
    left join facts as f
        on k.kpi_id = f.kpi_id and f.slice_type = 'Overall'
    group by
        k.kpi_id, k.is_snapshot, h.source_name, h.source_system, h.source_status, h.action_needed,
        h.last_synced_at_ist
),

-- every KPI has an Overall slice even with no data; other slices appear once they have a fact
slices as (
    select distinct
        kpi_id,
        slice_type,
        slice_value
    from facts
    union
    select
        kpi_id,
        'Overall' as slice_type,
        'All' as slice_value
    from kpis
),

valued as (
    select
        k.*,
        cov.source_name,
        cov.source_system,
        cov.source_status,
        cov.action_needed,
        s.slice_type,
        s.slice_value,
        p.period_type,
        p.period_type_order,
        p.period_start,
        p.period_end,
        p.period_label,
        p.fy_label,
        p.fy_start_year,
        p.fy_quarter,
        a.as_of_date,
        cov.coverage_start,
        cov.coverage_end,
        pt.value_sum as period_value_sum,
        pt.denominator_sum,
        case
            when k.is_snapshot then pt.kpi_id is not null
            else
                coalesce(
                    cov.coverage_start <= p.period_end
                    and cov.coverage_end >= p.period_start,
                    false
                )
        end as has_data,
        case k.aggregation
            when 'distinct' then coalesce(pt.distinct_count, 0)
            when 'sum' then coalesce(pt.value_sum, 0)
            when 'cumulative' then coalesce(ct.value_sum, 0)
            when 'ratio'
                then
                    round(
                        case when k.unit = 'percent' then 100 else 1 end
                        * pt.value_sum / nullif(pt.denominator_sum, 0),
                        case when k.unit = 'percent' then 1 else 2 end
                    )
        end as raw_value
    from kpis as k
    inner join slices as s
        on k.kpi_id = s.kpi_id
    inner join coverage as cov
        on k.kpi_id = cov.kpi_id
    cross join periods as p
    cross join as_of as a
    left join period_totals as pt
        on
            k.kpi_id = pt.kpi_id
            and s.slice_type = pt.slice_type
            and s.slice_value = pt.slice_value
            and p.period_type = pt.period_type
            and p.period_start = pt.period_start
    left join cumulative_totals as ct
        on
            k.kpi_id = ct.kpi_id
            and s.slice_type = ct.slice_type
            and s.slice_value = ct.slice_value
            and p.period_type = ct.period_type
            and p.period_start = ct.period_start
    where
        not k.is_snapshot
        or pt.kpi_id is not null
        or a.as_of_date between p.period_start and p.period_end
),

compared as (
    select
        *,
        case when has_data then raw_value end as actual_value,
        case
            when has_data and source_status = 'Pilot data only' then 'Pilot data only'
            when is_snapshot and has_data then 'Complete'
            when coverage_start is null then 'Awaiting sheet data'
            when not has_data then 'No data for period'
            when as_of_date between period_start and period_end then 'Period in progress'
            when coverage_start <= period_start and coverage_end >= period_end then 'Complete'
            else 'Partial data'
        end as data_status
    from valued
),

lagged as (
    select
        *,
        lag(actual_value) over w as previous_period_value,
        lag(data_status) over w as previous_period_status,
        coalesce(
            period_end = max(period_end) filter (where period_end < as_of_date) over (
                partition by kpi_id, slice_type, slice_value, period_type
            ),
            false
        ) as is_last_completed_period
    from compared
    window w as (partition by kpi_id, slice_type, slice_value, period_type order by period_start)
),

-- a change is only fair between two finished, fully covered periods
with_change as (
    select
        *,
        case
            when data_status = 'Complete' and previous_period_status = 'Complete'
                then actual_value - previous_period_value
        end as change_vs_previous
    from lagged
)

select
    l.kpi_id,
    l.kpi_name,
    -- numbered, so tables that can only sort by a visible column keep the KPI sheet's order
    lpad(l.display_order::text, 2, '0') || '. ' || l.kpi_name
    || case
        when l.unit = 'percent' and position('%' in l.kpi_name) = 0 then ' (%)'
        when l.unit = 'rating' then ' (1-5)'
        else ''
    end as kpi_label,
    l.kpi_group,
    l.is_core_kpi,
    l.display_order,
    l.unit,
    l.kpi_definition,
    l.slice_type,
    l.slice_value,
    l.period_type,
    l.period_type_order,
    l.period_label,
    l.period_start,
    l.period_end,
    l.fy_label,
    l.fy_start_year,
    l.fy_quarter as period_quarter,
    l.actual_value,
    case when l.aggregation = 'ratio' and l.has_data then l.period_value_sum end as numerator,
    case when l.aggregation = 'ratio' and l.has_data then l.denominator_sum end as denominator,
    l.previous_period_value,
    l.previous_period_status,
    l.change_vs_previous,
    case
        when l.unit <> 'percent'
            then round(100.0 * l.change_vs_previous / nullif(l.previous_period_value, 0), 1)
    end as change_pct_vs_previous,
    case
        when l.change_vs_previous > 0 then 'Up'
        when l.change_vs_previous < 0 then 'Down'
        when l.change_vs_previous = 0 then 'Flat'
    end as trend_vs_previous,
    l.data_status,
    case
        when ls.aggregation = 'ratio' and ls.unit = 'percent'
            then round(100 * ls.value_sum / nullif(ls.denominator_sum, 0), 1)
        when ls.aggregation = 'ratio' then round(ls.value_sum / nullif(ls.denominator_sum, 0), 2)
        else ls.value_sum
    end as latest_available_value,
    ls.denominator_sum as latest_available_denominator,
    {{ financial_year_label('ls.snapshot_fy', 'fy_short') }} as latest_available_fy,
    l.source_system,
    l.source_name,
    l.source_status,
    l.action_needed,
    l.coverage_start,
    l.coverage_end,
    l.as_of_date between l.period_start and l.period_end as is_current_period,
    l.is_last_completed_period,
    l.as_of_date
from with_change as l
left join latest_snapshot as ls
    on l.kpi_id = ls.kpi_id and l.slice_type = ls.slice_type and l.slice_value = ls.slice_value
