{{ config(
  materialized='incremental',
  incremental_strategy='delete+insert',
  unique_key=['business_account_id', 'snapshot_date'],
  on_schema_change='append_new_columns',
  full_refresh=false,
  tags=["marcomms", "staging"]
) }}

-- Instagram account snapshot, one row per business account per day (IST) the sync ran.
-- IMPORTANT - this model is the ONLY place follower-total history exists. The source users
-- stream is a single current row, overwritten on every sync, so each dbt run upserts today's
-- row here and older days are kept. History therefore starts on the first run of this model
-- (2026-12-24) and cannot be backfilled from the API.
-- full_refresh=false: a `dbt run --full-refresh` leaves this table alone, because rebuilding it
-- would throw that history away. To genuinely rebuild, drop the table by hand first.
-- if Airbyte syncs more than once on a day, the latest extract of that day wins.

with source as (
    select
        nullif(btrim(id::text), '') as business_account_id,
        ig_id::text as ig_user_id,
        nullif(btrim(page_id::text), '') as facebook_page_id,
        nullif(btrim(username::text), '') as username,
        nullif(btrim(name::text), '') as account_name,
        followers_count::bigint as followers_count,
        follows_count::bigint as follows_count,
        media_count::bigint as media_count,
        _airbyte_extracted_at as extracted_at,
        (_airbyte_extracted_at at time zone 'Asia/Kolkata')::date as snapshot_date
    from {{ source('marcomms_instagram', 'users') }}
),

latest_per_day as (
    select
        *,
        row_number() over (
            partition by business_account_id, snapshot_date
            order by extracted_at desc
        ) as row_rank
    from source
    where business_account_id is not null
)

select
    business_account_id,
    snapshot_date,
    ig_user_id,
    facebook_page_id,
    username,
    account_name,
    followers_count,
    follows_count,
    media_count,
    extracted_at
from latest_per_day
where row_rank = 1
