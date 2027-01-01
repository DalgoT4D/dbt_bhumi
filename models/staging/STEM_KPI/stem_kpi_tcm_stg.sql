{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Trainer competency ratings (sheet "TCM TRACKER"), one row per trainer.
-- the year comes from the consolidated rating column's own header ("2025_26 Consolidated
-- Rating"), so renaming that header for the new year moves the ratings to it automatically.
-- ratings run 1-5 with decimals; the level is the whole number part, so Level 3 = 3.00 and up.

with source as (
    {{ stem_kpi_sheet_rows('tcm') }}
),

-- picks the newest "<year> Consolidated Rating" column present in the row
with_rating as (
    select
        s.*,
        r.rating_key,
        r.rating_value
    from source as s
    left join lateral (
        select
            e.key as rating_key,
            e.value as rating_value
        from jsonb_each_text(s.row_data) as e
        where e.key ~ '^20\d{4}consolidatedrating$'
        order by e.key desc
        limit 1
    ) as r on true
),

cleaned as (
    select
        coalesce(left(rating_key, 4)::integer, undated_fy_start_year) as fy_start_year,
        {{ stem_kpi_text("row_data ->> 'nameofthetrainer'") }} as trainer_name,
        {{ stem_kpi_trainer_key("row_data ->> 'nameofthetrainer'") }} as trainer_key,
        {{ stem_kpi_donor("row_data ->> 'donor'") }} as donor,
        {{ stem_kpi_manager("row_data ->> 'manager'") }} as manager,
        {{ stem_kpi_text("row_data ->> 'trainerlocation'") }} as trainer_location,
        {{ stem_kpi_district("row_data ->> 'trainerlocation'") }} as district,
        initcap({{ stem_kpi_text("row_data ->> 'status'") }}) as trainer_status,
        round({{ stem_kpi_num("row_data ->> 'baseline'") }}, 2) as rating_baseline,
        round({{ stem_kpi_num("row_data ->> 'q2'") }}, 2) as rating_q2,
        round({{ stem_kpi_num("row_data ->> 'q3'") }}, 2) as rating_q3,
        round({{ stem_kpi_num("row_data ->> 'q4'") }}, 2) as rating_q4,
        round({{ stem_kpi_num('rating_value') }}, 2) as consolidated_rating,
        extracted_at
    from with_rating
)

select
    fy_start_year,
    trainer_name,
    trainer_key,
    donor,
    manager,
    trainer_location,
    district,
    trainer_status,
    rating_baseline,
    rating_q2,
    rating_q3,
    rating_q4,
    consolidated_rating,
    floor(consolidated_rating)::integer as competency_level,
    consolidated_rating >= 3 as is_level_3_plus,
    consolidated_rating - rating_baseline as improvement_since_baseline,
    extracted_at
from cleaned
where trainer_name is not null
