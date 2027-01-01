{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Classes taken by school teachers using the STEM lab, one row per class.
-- only classes dated in the reported years are shown, so this stays empty until the team enters
-- 2026-27 classes; stem_kpi_source_health_prd shows what the sheet holds meanwhile.

select
    c.class_date,
    cal.fy_label,
    cal.fy_start_year,
    cal.fy_quarter,
    cal.fy_quarter_label,
    cal.month_start_date,
    cal.month_label,
    cal.fy_month_no,
    cal.is_current_fy,
    1 as class_count,
    c.school_name,
    c.school_key,
    coalesce(c.donor, 'Not recorded') as donor,
    coalesce(c.district, 'Not recorded') as district,
    coalesce(t.manager, dm.manager, 'Not recorded') as manager,
    coalesce(t.trainer_name, initcap(c.trainer_name_raw), 'Not recorded') as trainer_name,
    md5(lower(coalesce(c.teacher_name, '')) || '|' || c.school_key) as teacher_key,
    c.grade,
    c.section,
    c.subject,
    c.topic_covered,
    c.tool_kit_used
from {{ ref('stem_kpi_teacher_led_classes_stg') }} as c
inner join {{ ref('marcomms_calendar_int') }} as cal
    on c.class_date = cal.calendar_date
left join {{ ref('stem_kpi_trainer_names_int') }} as n
    on c.trainer_key = n.trainer_key
left join {{ ref('stem_kpi_trainers_int') }} as t
    on n.trainer_id = t.trainer_id
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on c.district = dm.district
where cal.fy_start_year >= {{ var('stem_kpi_first_fy') }}
