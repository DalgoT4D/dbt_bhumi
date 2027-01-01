{{ config(
  materialized='table',
  tags=["stem_kpi", "prod"]
) }}

-- Interns and volunteers, one row per engagement, counted in the month the team recorded it under.
-- only engagements in the reported years are shown. The sheet has no donor column, so donor
-- filters cannot apply here.

select
    v.engagement_month,
    cal.fy_label,
    cal.fy_start_year,
    cal.fy_quarter,
    cal.fy_quarter_label,
    cal.month_start_date,
    cal.month_label,
    cal.fy_month_no,
    cal.is_current_fy,
    v.start_date,
    v.end_date,
    v.volunteer_category,
    v.institution_name,
    v.activity_description,
    coalesce(v.district, 'Not recorded') as district,
    coalesce(v.manager, dm.manager, 'Not recorded') as manager,
    v.volunteers_engaged,
    v.total_hours
from {{ ref('stem_kpi_volunteers_stg') }} as v
inner join {{ ref('marcomms_calendar_int') }} as cal
    on v.engagement_month = cal.calendar_date
left join {{ ref('stem_kpi_district_managers_int') }} as dm
    on v.district = dm.district
where cal.fy_start_year >= {{ var('stem_kpi_first_fy') }}
