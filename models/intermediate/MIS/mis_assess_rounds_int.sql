{{ config(
  materialized='table',
  tags=["mis", "int"]
) }}

-- one row per current assessment round, with its project
-- rounds replaced by a newer version (deleted_at set) are left out
select
    r.id as round_id,
    r.code as round_code,
    r.project_id,
    pr.name as project_name,
    r.academic_year,
    r.grade,
    r.period,
    r.period_label,
    -- sorts periods in time order on charts
    case r.period
        when 'baseline' then 1
        when 'midline' then 2
        when 'endline' then 3
    end as period_order,
    r.tenant_id,
    r.created_at,
    r.updated_at
from {{ ref('mis_assess_rounds_stg') }} as r
left join {{ ref('mis_project_stg') }} as pr
    on r.project_id = pr.id
where r.deleted_at is null
