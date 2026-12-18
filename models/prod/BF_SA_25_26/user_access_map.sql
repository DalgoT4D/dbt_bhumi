{{ config(
  materialized='table',
  tags=["fsa_25_26", "prod"]
) }}

-- One row per user email for dashboard access:
-- fellows map to their own name and PM, PMs map to their PM name only.

with fellow_scl_cls_data as (
    select distinct
        fellow_email,
        fellow_name,
        pm_email,
        pm_name
    from {{ ref('fellow_scl_cls_data') }}
),

fellows as (
    select
        fellow_email as email,
        fellow_name,
        pm_name
    from fellow_scl_cls_data
    where fellow_email is not NULL
),

pms as (
    select
        pm_email as email,
        NULL::text as fellow_name,
        pm_name
    from fellow_scl_cls_data
    where pm_email is not NULL
)

select * from fellows
union
select * from pms
