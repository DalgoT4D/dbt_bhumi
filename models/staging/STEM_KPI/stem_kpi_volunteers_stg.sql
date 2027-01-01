{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Interns and volunteers (sheet "Volunteer Engagement x STP Schools"), one row per engagement.
-- a row can cover one intern or a whole college team; volunteers_engaged holds the head count
-- and total_hours the hours for the row as a whole.
-- an engagement counts in the month the team recorded it under (month + year columns).
-- names, e-mail addresses and phone numbers are left out.

with source as (
    {{ stem_kpi_sheet_rows('volunteers') }}
),

cleaned as materialized (
    select
        sheet_fy_start_year,
        initcap({{ stem_kpi_text("row_data ->> 'category'") }}) as volunteer_category,
        {{ stem_kpi_text("row_data ->> 'nameinstitutionname'") }} as institution_name,
        {{ stem_kpi_text("row_data ->> 'educationbackgroundcourseenrlolledin'") }} as education_background,
        {{ stem_kpi_text("row_data ->> 'activitiesengagedin'") }} as activity_description,
        {{ stem_kpi_district("row_data ->> 'clustermapped'") }} as district,
        {{ stem_kpi_manager("row_data ->> 'managermapped'") }} as manager,
        lower(left(btrim(row_data ->> 'internvolunteermonth'), 3)) as month_text,
        substring(row_data ->> 'volunteeryear' from '20\d{2}') as year_text,
        regexp_replace(row_data ->> 'startdate', '[^0-9./-]', '', 'g') as start_date_text,
        regexp_replace(row_data ->> 'enddate', '[^0-9./-]', '', 'g') as end_date_text,
        {{ stem_kpi_int("row_data ->> 'noofvolunteersinternsengaged'") }} as volunteers_engaged,
        {{ stem_kpi_num("row_data ->> 'totalinternhours'") }} as total_hours,
        extracted_at
    from source
),

dated as (
    select
        *,
        {{ validate_date('start_date_text') }} as start_date, -- noqa: LT02
        {{ validate_date('end_date_text') }} as end_date,
        case
            when
                month_text in ('jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec')
                and year_text is not null
                then to_date('01 ' || month_text || ' ' || year_text, 'DD Mon YYYY')
        end as labelled_month
    from cleaned
)

select
    sheet_fy_start_year,
    coalesce(labelled_month, date_trunc('month', coalesce(end_date, start_date))::date) as engagement_month,
    start_date,
    end_date,
    volunteer_category,
    institution_name,
    education_background,
    activity_description,
    district,
    manager,
    volunteers_engaged,
    total_hours,
    extracted_at
from dated
where volunteer_category is not null
