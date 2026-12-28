{{ config(
  materialized='table',
  tags=["marcomms", "staging"]
) }}

-- GA4 sessions by page, one row per GA4 property per day per page path exactly as GA4 reports it.
-- is_partial_day: see marcomms_ga4_website_overview_stg. This stream can be synced at a
-- different time from the other two, so its newest day can be partial when theirs is not.
-- the report holds many junk paths from crawlers that follow relative links in a loop
-- (/join-us/volunteer/kolkata/about-us/join/...), almost all with 1 session. They are kept
-- here; the page rules in marcomms_website_daily_int match exact pages so they never count.
-- page_path is trimmed and lower-cased with any query string, fragment and trailing slash
-- removed so that /Donate/?utm_source=x and /donate match one rule downstream. The raw path is
-- kept untouched, and stays the grain, because two raw paths can normalise to the same page -
-- GA4 even reports '/join/volunteer ' (trailing space) as a separate row, so trimming before
-- de-duplicating would drop real sessions.
-- sessions here count sessions that VIEWED the page, so summing across pages double counts a
-- session that viewed several of them.

with source as (
    {{ source_if_exists('marcomms_ga4', 'page_sessions', {
        '_airbyte_extracted_at': 'timestamptz',
        'property_id': 'varchar',
        'date': 'varchar',
        'pagePath': 'varchar',
        'sessions': 'bigint'
    }) }}
),

cleaned as (
    select
        nullif(btrim(property_id::text), '') as property_id,
        case
            when btrim(date::text) ~ '^\d{8}$' then to_date(btrim(date::text), 'YYYYMMDD')
            when btrim(date::text) ~ '^\d{4}-\d{2}-\d{2}$' then btrim(date::text)::date
        end as report_date,
        coalesce("pagePath"::text, '') as page_path_raw,
        sessions::bigint as sessions,
        _airbyte_extracted_at as extracted_at
    from source
),

deduped as (
    select
        *,
        row_number() over (
            partition by property_id, report_date, page_path_raw
            order by extracted_at desc
        ) as row_rank
    from cleaned
    where report_date is not null
)

select
    property_id,
    report_date,
    page_path_raw,
    coalesce(
        nullif(
            regexp_replace(lower(split_part(split_part(btrim(page_path_raw), '?', 1), '#', 1)), '(.)/+$', '\1'),
            ''
        ),
        '/'
    ) as page_path,
    sessions,
    report_date >= (extracted_at at time zone 'Asia/Kolkata')::date as is_partial_day,
    extracted_at
from deduped
where row_rank = 1
