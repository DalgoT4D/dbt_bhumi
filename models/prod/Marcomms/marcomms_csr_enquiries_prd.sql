{{ config(
  materialized='table',
  tags=["marcomms", "prod"]
) }}

-- Website partnership / CSR enquiries for the Marcomms dashboard, one row per enquiry, with FY
-- / quarter / month columns on the submission date. A supporting lead-generation measure; it is
-- not in the platform team's KPI sheet.
-- test entries (utm test/test) are excluded here so a plain row count is the enquiry count.
-- acquisition_channel: the enquirer's own answer to "How did you hear about us?" when given,
-- otherwise inferred from UTM tags (social sources -> Social Media, any other tag -> Other),
-- otherwise 'Not captured'. The question only exists on the form since 2024, so most older
-- enquiries are 'Not captured'.
-- no personal data - see marcomms_csr_enquiries_stg.

with enquiries as (
    select * from {{ ref('marcomms_csr_enquiries_stg') }}
    where not is_test
),

calendar as (
    select * from {{ ref('marcomms_calendar_int') }}
)

select
    e.submission_id,
    e.submitted_at,
    e.submitted_date,
    c.fy_label,
    c.fy_start_year,
    c.fy_quarter,
    c.fy_quarter_label,
    c.month_start_date,
    c.month_label,
    c.fy_month_no,
    coalesce(e.enquirer_type, 'Not captured') as enquirer_type,
    e.corporate_interest,
    e.designation,
    case
        when e.heard_about_us is not null then e.heard_about_us
        when e.utm_medium ~* 'social' or e.utm_source ~* 'social|linkedin|instagram|facebook|twitter|youtube'
            then 'Social Media'
        when e.utm_source is not null or e.utm_medium is not null then 'Other'
        else 'Not captured'
    end as acquisition_channel,
    e.heard_about_us,
    e.utm_source,
    e.utm_medium,
    e.utm_campaign,
    e.organization_name,
    e.salesforce_campaign_id,
    e.has_question
from enquiries as e
left join calendar as c on e.submitted_date = c.calendar_date
