{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Advanced STEM exposure events (sheet "Advanced STEM Exposure Details"), one row per event.
-- the sheet records a head count per event, not student names, so a child who attends two
-- events is counted twice.

with source as (
    {{ stem_kpi_sheet_rows('adv_exposure') }}
),

cleaned as materialized (
    select
        sheet_fy_start_year,
        regexp_replace(row_data ->> 'dateofthestemexposure', '[^0-9./-]', '', 'g') as date_text,
        {{ stem_kpi_donor("row_data ->> 'donor'") }} as donor,
        {{ stem_kpi_district("row_data ->> 'district'") }} as district,
        {{ stem_kpi_text("row_data ->> 'schoolname'") }} as school_name,
        {{ stem_kpi_text("row_data ->> 'topiccovered'") }} as topic_covered,
        {{ stem_kpi_text("row_data ->> 'institutionthatconductedtheexposureevent'") }} as institution_name,
        {{ stem_kpi_int("row_data ->> 'noofchildrenattended'") }} as children_attended,
        {{ stem_kpi_int("row_data ->> 'noofvolunteers'") }} as volunteers,
        extracted_at
    from source
),

dated as (
    select
        *,
        {{ validate_date('date_text') }} as event_date -- noqa: LT02
    from cleaned
)

select
    sheet_fy_start_year,
    event_date,
    donor,
    district,
    school_name,
    topic_covered,
    institution_name,
    children_attended,
    volunteers,
    extracted_at
from dated
where school_name is not null
