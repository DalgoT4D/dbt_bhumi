{{ config(
  materialized='table',
  tags=["marcomms", "staging"]
) }}

-- Website partnership / CSR contact form enquiries, one row per Jotform submission (Sep 2019
-- onward).
-- personal data is deliberately NOT carried: full / first / last name, business e-mail, phone
-- number and the free-text question, which often repeats contact details. has_question records
-- that a question was asked. Organisation name and designation are kept - they describe the
-- organisation, not a private individual.
-- the form gained its "I am a" / interest / "how did you hear" fields around 2024; earlier
-- enquiries have them NULL.
-- corporate_interest keeps only the option's headline, dropping the explanatory tail
-- (e.g. "CSR Financial contribution - Would like to partner ..." -> "CSR Financial contribution").
-- submitted_at is Jotform's local timestamp; hours come unpadded (e.g. 8:06:07), hence \d{1,2}.
-- is_test flags rows tagged utm test/test so dashboards can exclude them.

with source as (
    select
        btrim("Submission_ID"::text) as submission_id,
        case
            when btrim("Submission_Date"::text) ~ '^\d{4}-\d{2}-\d{2} \d{1,2}:\d{2}(:\d{2})?$'
                then btrim("Submission_Date"::text)::timestamp
        end as submitted_at,
        case
            when btrim("Last_Update_Date"::text) ~ '^\d{4}-\d{2}-\d{2} \d{1,2}:\d{2}(:\d{2})?$'
                then btrim("Last_Update_Date"::text)::timestamp
        end as last_updated_at,
        nullif(btrim("I_am_a"::text), '') as enquirer_type,
        nullif(
            btrim(regexp_replace(btrim("I_am_a_corporate__I_am_interested_in"::text), '(\s+-|\s*-\s+).*$', '')),
            ''
        ) as corporate_interest,
        nullif(btrim("Designation"::text), '') as designation,
        nullif(btrim("How_Did_You_Hear_About_Us_"::text), '') as heard_about_us,
        nullif(btrim(utm_source::text), '') as utm_source,
        nullif(btrim(utm_medium::text), '') as utm_medium,
        nullif(btrim(utm_campaign::text), '') as utm_campaign,
        nullif(btrim("Organization__Company_Name"::text), '') as organization_name,
        nullif(btrim("Corporate_Website"::text), '') as corporate_website,
        nullif(btrim("Salesforce_CampaignId"::text), '') as salesforce_campaign_id,
        nullif(btrim("Type_a_question"::text), '') is not null as has_question,
        _airbyte_extracted_at as extracted_at
    from {{ source('marcomms_gsheet', 'CSR_Contact') }}
    where nullif(btrim("Submission_ID"::text), '') is not null
)

select
    submission_id,
    submitted_at,
    submitted_at::date as submitted_date,
    last_updated_at,
    enquirer_type,
    corporate_interest,
    designation,
    heard_about_us,
    utm_source,
    utm_medium,
    utm_campaign,
    organization_name,
    corporate_website,
    salesforce_campaign_id,
    has_question,
    coalesce(lower(utm_source) = 'test' or lower(utm_medium) = 'test', false) as is_test,
    extracted_at
from source
