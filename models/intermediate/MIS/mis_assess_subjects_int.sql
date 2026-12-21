{{ config(
  materialized='table',
  tags=["mis", "int"]
) }}

-- each subject with its parent group (e.g. Maths under "STEM" or under "Fellowship FLN")
with subjects as (
    select
        s.id,
        s.key,
        s.name,
        s.display_order,
        s.parent_id,
        -- holder rows are placeholders, not real groups
        case when not coalesce(p.is_holder, false) then p.name end as parent_name
    from {{ ref('mis_subjects_stg') }} as s
    left join {{ ref('mis_subjects_stg') }} as p
        on s.parent_id = p.id
)

-- one row per subject assessed in a current round
-- rows that were replaced (deleted_at set) or that belong to a replaced round are left out
select
    asub.id as assessment_subject_id,
    r.round_id,
    r.round_code,
    r.project_id,
    r.project_name,
    r.academic_year,
    r.grade,
    r.period,
    r.period_label,
    r.period_order,
    asub.subject_id,
    sj.key as subject_key,
    sj.name as subject_name,
    sj.parent_id as subject_group_id,
    sj.parent_name as subject_group_name,
    -- tells apart subjects with the same name ("Fellowship FLN / Maths" vs "Fellowship STEM / Maths")
    concat_ws(' / ', sj.parent_name, sj.name) as subject_full_name,
    sj.display_order as subject_display_order,
    asub.assessment_type,
    asub.scale,
    asub.max_marks,
    asub.external_code,
    asub.is_active,
    asub.include_in_overall,
    asub.tenant_id,
    asub.created_at,
    asub.updated_at
from {{ ref('mis_assess_subjects_stg') }} as asub
inner join {{ ref('mis_assess_rounds_int') }} as r
    on asub.round_id = r.round_id
left join subjects as sj
    on asub.subject_id = sj.id
where asub.deleted_at is null
