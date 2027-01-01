{{ config(
  materialized='table',
  tags=["stem_kpi", "int"]
) }}

-- STEM trainers, one row per person: every Kindkart trainer plus trainers who are only in the
-- competency (TCM) sheet, with their latest competency rating.
-- Kindkart's test trainers are left out, as are inactive entries with no manager.

with kindkart as (
    select
        t.id as trainer_id,
        t.full_name as trainer_name,
        initcap(t.status) as trainer_status,
        n.display_name as manager,
        {{ stem_kpi_district('t.district_key') }} as district
    from {{ ref('mis_trainer_stg') }} as t
    left join {{ ref('stem_kpi_kindkart_names_stg') }} as n
        on t.current_pm_id = n.kindkart_id and n.entity_type = 'manager'
    where
        t.full_name !~* '\mtest\M'
        and not (t.status = 'inactive' and t.current_pm_id is null)
),

tcm as (
    select distinct on (coalesce(m.trainer_id, c.trainer_key))
        c.*,
        m.trainer_id
    from {{ ref('stem_kpi_tcm_stg') }} as c
    left join {{ ref('stem_kpi_trainer_names_int') }} as m
        on c.trainer_key = m.trainer_key
    order by
        coalesce(m.trainer_id, c.trainer_key) asc, c.fy_start_year desc, c.consolidated_rating desc nulls last
)

select
    k.trainer_id,
    coalesce(k.trainer_name, c.trainer_name) as trainer_name,
    coalesce(k.trainer_status, c.trainer_status) as trainer_status,
    coalesce(k.manager, c.manager, 'Not recorded') as manager,
    coalesce(k.district, c.district, 'Not recorded') as district,
    case
        when k.trainer_id is not null and c.trainer_name is not null then 'Kindkart and TCM sheet'
        when k.trainer_id is not null then 'Kindkart only'
        else 'TCM sheet only'
    end as found_in,
    c.fy_start_year as rating_fy_start_year,
    c.rating_baseline,
    c.rating_q2,
    c.rating_q3,
    c.rating_q4,
    c.consolidated_rating,
    c.competency_level,
    c.is_level_3_plus,
    c.improvement_since_baseline
from kindkart as k
full outer join tcm as c
    on k.trainer_id = c.trainer_id
