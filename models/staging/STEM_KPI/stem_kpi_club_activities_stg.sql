{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- STEM club activities (sheet "STEM CLUB TRACKER", tab List of Activities), one row per activity.
-- dates are typed as day-month-year, but Google Sheets stored some as month-day-year
-- ("07-08-2026" in a June-July row is 8 July, not 7 August). Each date is read both ways and the
-- month-first reading is used only when it lands closer to the row's MONTH column.
-- activity_date is the actual date, else the planned date, else the 1st of the MONTH column; dates
-- outside the sheet's financial year are typing mistakes ("18-02-2026" in an August row) and are
-- passed over. A blank donor or district is filled from other rows for the same school.

with source as (
    {{ stem_kpi_sheet_rows('club_activities') }}
),

cleaned as (
    select
        sheet_fy_start_year,
        {{ stem_kpi_int("row_data ->> 'sno'") }} as row_no,
        {{ stem_kpi_donor("row_data ->> 'donor'") }} as donor,
        {{ stem_kpi_district("row_data ->> 'district'") }} as district,
        {{ stem_kpi_text("row_data ->> 'school'") }} as school_name,
        {{ stem_kpi_text("row_data ->> 'trainer'") }} as trainer_name_raw,
        {{ stem_kpi_trainer_key("row_data ->> 'trainer'") }} as trainer_key,
        initcap({{ stem_kpi_text("replace(row_data ->> 'activity', '\"', '')") }}) as activity_type,
        initcap({{ stem_kpi_text("row_data ->> 'stemgoalalignment'") }}) as stem_goal,
        case
            when row_data ->> 'status' ~* '^complete' then 'Completed'
            when row_data ->> 'status' ~* '^in progress' then 'In progress'
            when row_data ->> 'status' ~* '^planned' then 'Planned'
            else 'Not recorded'
        end as activity_status,
        lower(left(btrim(row_data ->> 'month'), 3)) as month_text,
        regexp_replace(row_data ->> 'actualdate', '[^0-9./-]', '', 'g') as actual_date_text,
        regexp_replace(row_data ->> 'planneddate', '[^0-9./-]', '', 'g') as planned_date_text,
        {{ stem_kpi_int("row_data ->> 'countofstudentsengaged'") }} as students_engaged,
        {{ stem_kpi_int("row_data ->> 'countofteachersengaged'") }} as teachers_engaged,
        extracted_at
    from source
),

-- the MONTH column as a date in the sheet's financial year (Apr-Dec first year, Jan-Mar second)
with_month as materialized (
    select
        *,
        case
            when month_text in ('apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec')
                then to_date('01 ' || month_text || ' ' || sheet_fy_start_year::text, 'DD Mon YYYY')
            when month_text in ('jan', 'feb', 'mar')
                then to_date('01 ' || month_text || ' ' || (sheet_fy_start_year + 1)::text, 'DD Mon YYYY')
        end as labelled_month,
        regexp_replace(actual_date_text, '^(\d+)([./-])(\d+)([./-]\d+)$', '\3\2\1\4') as actual_date_swapped_text,
        regexp_replace(planned_date_text, '^(\d+)([./-])(\d+)([./-]\d+)$', '\3\2\1\4') as planned_date_swapped_text
    from cleaned
),

parsed as materialized (
    select
        *,
        {{ validate_date('actual_date_text') }} as actual_day_first, -- noqa: LT02
        {{ validate_date('actual_date_swapped_text') }} as actual_month_first,
        {{ validate_date('planned_date_text') }} as planned_day_first,
        {{ validate_date('planned_date_swapped_text') }} as planned_month_first
    from with_month
),

resolved as (
    select
        *,
        case
            when abs(actual_month_first - labelled_month) < abs(actual_day_first - labelled_month) - 15
                then actual_month_first
            else actual_day_first
        end as actual_date,
        case
            when abs(planned_month_first - labelled_month) < abs(planned_day_first - labelled_month) - 15
                then planned_month_first
            else planned_day_first
        end as planned_date
    from parsed
),

keyed as (
    select
        *,
        {{ stem_kpi_school_key('school_name') }} as school_key,
        make_date(sheet_fy_start_year, 4, 1) as fy_start,
        make_date(sheet_fy_start_year + 1, 3, 31) as fy_end
    from resolved
    where school_name is not null
)

select
    sheet_fy_start_year,
    row_no,
    coalesce(
        case when actual_date between fy_start and fy_end then actual_date end,
        case when planned_date between fy_start and fy_end then planned_date end,
        labelled_month
    ) as activity_date,
    planned_date,
    actual_date,
    labelled_month,
    activity_status,
    activity_status = 'Completed' as is_completed,
    activity_type,
    stem_goal,
    coalesce(donor, max(donor) over (partition by school_key)) as donor,
    coalesce(district, max(district) over (partition by school_key)) as district,
    school_name,
    school_key,
    trainer_name_raw,
    trainer_key,
    students_engaged,
    teachers_engaged,
    extracted_at
from keyed
