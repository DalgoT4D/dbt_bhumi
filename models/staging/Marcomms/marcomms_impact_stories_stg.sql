{{ config(
  materialized='table',
  tags=["marcomms", "staging"]
) }}

-- Impact story submissions, one row per story submitted through the Jotform story form.
-- the sheet's last row is a colour legend ("GREEN = Posted / RED = Not Posted") with no
-- Submission_ID; it is dropped. IMPORTANT: that legend is the only record of whether a story
-- was posted - the status lives in cell colour, which Airbyte cannot sync - so this model can
-- say a story was SUBMITTED but not that it was PUBLISHED.
-- story_date: the form's Date field is mostly MM-DD-YYYY, but some rows were typed DD-MM-YYYY
-- (e.g. 12-06-2026 on a story submitted 2026-07-04 can only be 12 June). Month-first is tried
-- first and kept if it is a real date on or before the submission date; otherwise day-first is
-- tried under the same rule; otherwise NULL, with the raw text kept in story_date_raw.
-- personal data is left out: submitter e-mail, beneficiary name and the testimonial text, which
-- name beneficiaries, many of them school children. has_testimonial records that one exists.
-- donor names are typed free-hand; the one known misspelling (Stellanties) is folded into
-- Stellantis and case is otherwise left as typed, since initcap would mangle L&T, DxC etc.
-- is_duplicate_submission: the same story is sometimes submitted more than once (one
-- Stellantis summer-camp story was sent three times, with three different Date values). A
-- submission whose summary matches an EARLIER one, ignoring case, spaces and punctuation, is
-- flagged; the first submission stays the original. Rows are flagged rather than dropped so
-- the count still ties back to the sheet. Story codes are NOT used for this - teams reuse them
-- for genuinely different stories (e.g. Kone123, Stell-GHS-Melnalathur).

with source as (
    select
        btrim("Submission_ID"::text) as submission_id,
        nullif(btrim("Story_ID_"::text), '') as story_code,
        case
            when btrim("Submission_Date"::text) ~ '^\d{4}-\d{2}-\d{2} \d{1,2}:\d{2}(:\d{2})?$'
                then btrim("Submission_Date"::text)::timestamp
        end as submitted_at,
        nullif(btrim("Date"::text), '') as story_date_raw,
        nullif(regexp_replace(btrim("Program_Reported"::text), '\s*-\s*', ' - ', 'g'), '') as program,
        nullif(btrim("Location"::text), '') as location,
        nullif(btrim("Donor_Name"::text), '') as donor_name_raw,
        nullif(btrim("Key_Impact_Metric"::text), '') as key_impact_metric,
        case
            when lower(btrim("Consent_Record"::text)) in ('yes', 'y') then true
            when lower(btrim("Consent_Record"::text)) in ('no', 'n') then false
        end as has_consent,
        nullif(btrim("Story_Summary"::text), '') as story_summary,
        nullif(btrim("Direct_Quote___Testimonial"::text), '') is not null as has_testimonial,
        coalesce(btrim("Photo_Drive_Link"::text) ~* '^https?://', false) as has_photo,
        nullif(btrim("Photo_Drive_Link"::text), '') as photo_link,
        nullif(btrim("Submitter_Name"::text), '') as submitter_name,
        _airbyte_extracted_at as extracted_at
    from {{ source('marcomms_gsheet', 'Form_responses') }}
    where nullif(btrim("Submission_ID"::text), '') is not null
),

date_parts as (
    select
        *,
        submitted_at::date as submitted_date,
        case
            when story_date_raw ~ '^\d{1,2}[-/.]\d{1,2}[-/.]\d{4}$'
                then split_part(regexp_replace(story_date_raw, '[/.]', '-', 'g'), '-', 1)::integer
        end as part_1,
        case
            when story_date_raw ~ '^\d{1,2}[-/.]\d{1,2}[-/.]\d{4}$'
                then split_part(regexp_replace(story_date_raw, '[/.]', '-', 'g'), '-', 2)::integer
        end as part_2,
        case
            when story_date_raw ~ '^\d{1,2}[-/.]\d{1,2}[-/.]\d{4}$'
                then split_part(regexp_replace(story_date_raw, '[/.]', '-', 'g'), '-', 3)::integer
        end as part_year
    from source
),

-- nested CASEs, not AND, so make_date is only ever reached with a valid month: Postgres does
-- not promise left-to-right evaluation of AND, and make_date raises on month 13.
candidates as (
    select
        *,
        case
            when part_year between 2000 and 2100 and part_1 between 1 and 12 and part_2 between 1 and 31
                then
                    case
                        when part_2 <= extract(day from make_date(part_year, part_1, 1) + interval '1 month - 1 day')
                            then make_date(part_year, part_1, part_2)
                    end
        end as month_first_date,
        case
            when part_year between 2000 and 2100 and part_2 between 1 and 12 and part_1 between 1 and 31
                then
                    case
                        when part_1 <= extract(day from make_date(part_year, part_2, 1) + interval '1 month - 1 day')
                            then make_date(part_year, part_2, part_1)
                    end
        end as day_first_date
    from date_parts
)

select
    submission_id,
    story_code,
    submitted_at,
    submitted_date,
    case
        when month_first_date is not null and (submitted_date is null or month_first_date <= submitted_date)
            then month_first_date
        when day_first_date is not null and (submitted_date is null or day_first_date <= submitted_date)
            then day_first_date
    end as story_date,
    story_date_raw,
    program,
    location,
    case
        when lower(donor_name_raw) in ('stellantis', 'stellanties') then 'Stellantis'
        else donor_name_raw
    end as donor_name,
    donor_name_raw,
    key_impact_metric,
    has_consent,
    story_summary,
    has_testimonial,
    has_photo,
    photo_link,
    submitter_name,
    coalesce(
        row_number() over (
            partition by lower(regexp_replace(story_summary, '\W+', '', 'g'))
            order by submitted_at, submission_id
        ) > 1
        and story_summary is not null,
        false
    ) as is_duplicate_submission,
    extracted_at
from candidates
