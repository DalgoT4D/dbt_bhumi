{{ config(
  materialized='incremental',
  incremental_strategy='delete+insert',
  unique_key=['snapshot_date'],
  on_schema_change='append_new_columns',
  full_refresh=false,
  tags=["marcomms", "staging"]
) }}

-- LinkedIn page follower total, one row per day (IST) the sync ran.
-- IMPORTANT - this model is the ONLY place LinkedIn follower history exists. The source is a
-- single row holding today's total, overwritten on every sync; LinkedIn's API offers no
-- historical follower counts through the streams currently enabled. Each dbt run upserts
-- today's total here, so follower growth is measurable only from the first run of this model
-- (2026-12-24) onward. Enabling the connector's time-bound follower statistics would give real
-- daily follower gains with up to 12 months of backfill (see this model's schema.yml entry).
-- full_refresh=false: a `dbt run --full-refresh` leaves this table alone, because rebuilding it
-- would throw that history away. To genuinely rebuild, drop the table by hand first.
-- total_follower_count carries no organisation key; the connector is configured for one page,
-- so the organisation is taken from organization_lookup, and left NULL if that ever holds more
-- than one organisation rather than guessing.

with organisation as (
    select
        case when count(*) = 1 then max("_URN") end as organization_urn,
        case when count(*) = 1 then max("localizedName") end as organization_name
    from {{ source('marcomms_linkedin', 'organization_lookup') }}
),

source as (
    select
        "firstDegreeSize"::bigint as total_followers,
        _airbyte_extracted_at as extracted_at,
        (_airbyte_extracted_at at time zone 'Asia/Kolkata')::date as snapshot_date
    from {{ source('marcomms_linkedin', 'total_follower_count') }}
),

latest_per_day as (
    select
        *,
        row_number() over (partition by snapshot_date order by extracted_at desc) as row_rank
    from source
)

select
    l.snapshot_date,
    o.organization_urn,
    o.organization_name,
    l.total_followers,
    l.extracted_at
from latest_per_day as l
cross join organisation as o
where l.row_rank = 1
