{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- STEM clubs set up in schools (sheet "STEM CLUB TRACKER", tab List of Clubs), one row per club.
-- a standing list: every club on it counts as set up. Start dates are informational, as a few are
-- typed with the wrong year.

with source as (
    {{ stem_kpi_sheet_rows('clubs') }}
),

cleaned as materialized (
    select
        sheet_fy_start_year,
        {{ stem_kpi_donor("row_data ->> 'donor'") }} as donor,
        {{ stem_kpi_district("row_data ->> 'district'") }} as district,
        {{ stem_kpi_text("row_data ->> 'school'") }} as school_name,
        {{ stem_kpi_text("row_data ->> 'trainer'") }} as trainer_name_raw,
        {{ stem_kpi_trainer_key("row_data ->> 'trainer'") }} as trainer_key,
        {{ stem_kpi_manager("row_data ->> 'manager'") }} as manager,
        regexp_replace(row_data ->> 'stemclubstartdate', '[^0-9./-]', '', 'g') as start_date_text,
        regexp_replace(row_data ->> 'dateoforientationtoschool', '[^0-9./-]', '', 'g') as orientation_date_text,
        extracted_at
    from source
),

dated as (
    select
        *,
        {{ validate_date('start_date_text') }} as club_start_date, -- noqa: LT02
        {{ validate_date('orientation_date_text') }} as school_orientation_date
    from cleaned
)

select
    sheet_fy_start_year,
    donor,
    district,
    school_name,
    {{ stem_kpi_school_key('school_name') }} as school_key,
    trainer_name_raw,
    trainer_key,
    manager,
    club_start_date,
    school_orientation_date,
    extracted_at
from dated
where school_name is not null
