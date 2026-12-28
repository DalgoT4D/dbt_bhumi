{{ config(
  materialized='table',
  tags=["marcomms", "int"]
) }}

-- Marcomms reporting calendar, one row per day from 1 Apr 2015 (FY 2015-16, the year of the
-- first @bhumiorg Instagram post, Aug 2015) to 31 Mar of the current FY.
-- every marcomms prod table joins here for its period columns, so FY, quarter and month are
-- labelled one way across the whole dashboard.
-- Indian financial year: April-March. FY quarters: Q1 Apr-Jun, Q2 Jul-Sep, Q3 Oct-Dec,
-- Q4 Jan-Mar - the same convention as the CV and FSA models. Because the FY starts on a
-- calendar-quarter boundary, FY quarter start / end dates equal calendar quarter dates.
-- "today" is the IST date, since the database clock runs on UTC.

with today as (
    select (now() at time zone 'Asia/Kolkata')::date as as_of_date
),

spine as (
    select
        generate_series(
            date '2015-04-01',
            make_date(({{ financial_year_start_year('today.as_of_date') }}) + 1, 3, 31),
            interval '1 day'
        )::date as calendar_date
    from today
),

with_fy as (
    select
        s.calendar_date,
        t.as_of_date,
        {{ financial_year_start_year('s.calendar_date') }} as fy_start_year,
        extract(quarter from s.calendar_date - interval '3 months')::integer as fy_quarter_no
    from spine as s
    cross join today as t
)

select
    calendar_date,
    fy_start_year,
    {{ financial_year_label('fy_start_year', 'fy_short') }} as fy_label,
    make_date(fy_start_year, 4, 1) as fy_start_date,
    make_date(fy_start_year + 1, 3, 31) as fy_end_date,
    fy_quarter_no,
    'Q' || fy_quarter_no::text as fy_quarter,
    {{ financial_year_label('fy_start_year', 'fy_short') }} || ' Q' || fy_quarter_no::text as fy_quarter_label,
    date_trunc('quarter', calendar_date)::date as quarter_start_date,
    (date_trunc('quarter', calendar_date) + interval '3 months - 1 day')::date as quarter_end_date,
    date_trunc('month', calendar_date)::date as month_start_date,
    (date_trunc('month', calendar_date) + interval '1 month - 1 day')::date as month_end_date,
    to_char(calendar_date, 'Mon YYYY') as month_label,
    ((extract(month from calendar_date)::integer + 8) % 12) + 1 as fy_month_no,
    date_trunc('week', calendar_date)::date as week_start_date,
    calendar_date > as_of_date as is_future,
    fy_start_year = {{ financial_year_start_year('as_of_date') }} as is_current_fy,
    date_trunc('quarter', calendar_date) = date_trunc('quarter', as_of_date) as is_current_quarter,
    date_trunc('month', calendar_date) = date_trunc('month', as_of_date) as is_current_month
from with_fy
