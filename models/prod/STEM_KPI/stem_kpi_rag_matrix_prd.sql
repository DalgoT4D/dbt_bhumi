{{ config(
  materialized='table',
  enabled=false,
  tags=["stem_kpi", "prod"]
) }}

-- SWITCHED OFF: the STEM team has not agreed the RAG rules yet. The limits below are last year's.
-- Once they are agreed, remove enabled=false above; nothing else depends on this model.
--
-- STEM RAG matrix: one row per donor, district, manager or trainer, per graded KPI and period, for
-- a heatmap. Filter slice_type to one value and period_type to Month, Quarter or Financial Year.
-- grades use the STEM RAG parameter sheet: Black, Red, Amber, Green, Gold from low to high.
-- where a KPI has no figure for this year yet, the newest earlier one is graded instead and
-- graded_from names its year. graded_base is the number of classes, teachers or trainers behind the
-- grade; a percentage on fewer than 10 reads 'Too few to grade'. Parameters with no usable source this year (experiment-based
-- lessons, teacher-led classes, active clubs, advanced exposure) are not graded.

-- which scorecard KPI each row of the RAG parameter sheet grades
with graded_kpis as (
    select
        'CLASSES_CONDUCTED_PCT' as kpi_id,
        'Planned classes conducted' as rag_parameter
    union all
    select
        'TEACHER_CHAMPIONS_PCT' as kpi_id,
        '% of Teachers in Level.3 on Teacher champion rubrics' as rag_parameter
    union all
    select
        'TRAINER_AVG_RATING' as kpi_id,
        'No of Trainers in Level.3 on Rubrics' as rag_parameter
),

graded as (
    select
        s.*,
        k.rag_parameter,
        coalesce(s.actual_value, s.latest_available_value) as graded_value,
        case when s.actual_value is not null then s.denominator else s.latest_available_denominator end
            as graded_base,
        case when s.actual_value is not null then s.period_label else s.latest_available_fy end as graded_from,
        round(
            coalesce(s.actual_value, s.latest_available_value) / case when s.unit = 'percent' then 100.0 else 1.0 end,
            2
        ) as graded_share
    from {{ ref('stem_kpi_scorecard_prd') }} as s
    inner join graded_kpis as k
        on s.kpi_id = k.kpi_id
),

rated as (
    select
        g.*,
        case
            when g.unit = 'percent' and g.graded_base < 10 then 'Too few to grade'
            when g.graded_share <= r.black_percent_comp then 'Black'
            when g.graded_share <= r.red_percent_comp then 'Red'
            when g.graded_share <= r.amber_percent_comp then 'Amber'
            when g.graded_share <= r.green_percent_comp then 'Green'
            else 'Gold'
        end as matrix_rag_status
    from graded as g
    inner join {{ ref('stem_rag_params_stg') }} as r
        on g.rag_parameter = r.parameter
    where g.graded_value is not null
)

select
    slice_type,
    slice_value,
    period_type,
    period_type_order,
    period_label,
    period_start,
    fy_label,
    period_quarter,
    kpi_id,
    kpi_name,
    unit,
    graded_value,
    graded_base,
    graded_from,
    actual_value is null as is_earlier_year_value,
    matrix_rag_status as rag_status,
    array_position(array['Black', 'Red', 'Amber', 'Green', 'Gold'], matrix_rag_status) as rag_order,
    data_status,
    is_current_period,
    is_last_completed_period
from rated
