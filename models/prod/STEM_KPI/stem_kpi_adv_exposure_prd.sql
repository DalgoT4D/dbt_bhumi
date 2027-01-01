{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Advanced STEM exposure events, one row per event. Only events dated in the reported years are
-- shown. children_attended is a head count per event: a child at two events counts twice.

select
    e.event_date,
    cal.fy_label,
    cal.fy_start_year,
    cal.fy_quarter,
    cal.fy_quarter_label,
    cal.month_start_date,
    cal.month_label,
    cal.fy_month_no,
    cal.is_current_fy,
    1 as event_count,
    e.school_name,
    coalesce(e.donor, 'Not recorded') as donor,
    coalesce(e.district, 'Not recorded') as district,
    coalesce(dm.manager, 'Not recorded') as manager,
    e.topic_covered,
    e.institution_name,
    e.children_attended,
    e.volunteers
from {{ ref('stem_kpi_adv_exposure_stg') }} as e
inner join {{ ref('marcomms_calendar_int') }} as cal
    on e.event_date = cal.calendar_date
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on e.district = dm.district
where cal.fy_start_year >= {{ var('stem_kpi_first_fy') }}
