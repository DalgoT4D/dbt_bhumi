{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Classes taken by school teachers using the STEM lab (sheet "Teacher Led STEM Classes"), one
-- row per class. A date in the future is a typing mistake (e.g. 2028) and is left NULL, so the
-- class is listed as undated in stem_kpi_source_health_prd instead of landing in a wrong month.

with source as (
    {{ stem_kpi_sheet_rows('teacher_led_classes') }}
),

cleaned as materialized (
    select
        sheet_fy_start_year,
        -- "17//06/2025" -> "17/06/2025"
        regexp_replace(
            regexp_replace(row_data ->> 'date', '[^0-9./-]', '', 'g'), '([./-])[./-]+', '\1', 'g'
        ) as date_text,
        {{ stem_kpi_donor("row_data ->> 'donor'") }} as donor,
        {{ stem_kpi_district("row_data ->> 'district'") }} as district,
        {{ stem_kpi_text("row_data ->> 'schoolname'") }} as school_name,
        {{ stem_kpi_text("row_data ->> 'teachername'") }} as teacher_name,
        {{ stem_kpi_text("row_data ->> 'trainername'") }} as trainer_name_raw,
        {{ stem_kpi_trainer_key("row_data ->> 'trainername'") }} as trainer_key,
        {{ stem_kpi_text("row_data ->> 'grade'") }} as grade,
        upper(regexp_replace(row_data ->> 'section', '\s', '', 'g')) as section,
        {{ stem_kpi_text("row_data ->> 'subject'") }} as subject_raw,
        {{ stem_kpi_text("row_data ->> 'topiccovered'") }} as topic_covered,
        {{ stem_kpi_text("row_data ->> 'toolkitused'") }} as tool_kit_used,
        extracted_at
    from source
),

dated as (
    select
        *,
        {{ validate_date('date_text') }} as parsed_date -- noqa: LT02
    from cleaned
)

select
    sheet_fy_start_year,
    case when parsed_date <= (now() at time zone 'Asia/Kolkata')::date then parsed_date end as class_date,
    donor,
    district,
    school_name,
    {{ stem_kpi_school_key('school_name') }} as school_key,
    teacher_name,
    trainer_name_raw,
    trainer_key,
    grade,
    section,
    case
        when subject_raw ~* 'math' then 'Maths'
        when subject_raw ~* 'so[cg]ial' then 'Social Science'
        when subject_raw ~* 'scien|physic|chemis|biolog' then 'Science'
        when subject_raw ~* 'eng' then 'English'
        when subject_raw ~* 'tamil' then 'Tamil'
        else initcap(subject_raw)
    end as subject,
    topic_covered,
    tool_kit_used,
    extracted_at
from dated
where school_name is not null
