{{ config(
  materialized='table',
  tags=["stem_kpi", "int"]
) }}

-- The manager who leads most of the active Kindkart trainers in each district, one row per
-- district. Used for sheet rows that name no manager and no recognisable trainer.

with trainers as (
    select
        {{ stem_kpi_district('t.district_key') }} as district,
        n.display_name as manager,
        count(*) as trainers
    from {{ ref('mis_trainer_stg') }} as t
    inner join {{ ref('stem_kpi_kindkart_names_stg') }} as n
        on t.current_pm_id = n.kindkart_id and n.entity_type = 'manager'
    where
        t.full_name !~* '\mtest\M'
        and t.district_key is not null
    group by {{ stem_kpi_district('t.district_key') }}, n.display_name
)

select distinct on (district)
    district,
    manager,
    trainers as trainers_led
from trainers
order by district asc, trainers desc, manager asc
