{{ config(
  materialized='table',
  tags=["stem_kpi", "int"]
) }}

-- Links each trainer name typed in a Google Sheet to a Kindkart trainer, one row per name key.
-- the sheets spell names freely (Seetha / Seetha Eswari, Shobanrani / Shobhana Rani), so three
-- tests are tried in order, and a match is used only when exactly one trainer passes it:
--   1 exact      the same letters once initials are dropped
--   2 sound      the same consonants, ignoring vowels, h and y, double letters and g / k
--   3 prefix     one name begins with the other, as spelled or by sound
-- names that match nobody or more than one trainer keep trainer_id NULL.

with kindkart_trainers as (
    select
        id as trainer_id,
        {{ stem_kpi_trainer_key('full_name') }} as trainer_key
    from {{ ref('mis_trainer_stg') }}
    where full_name !~* '\mtest\M'
),

sheet_names as (
    select trainer_key from {{ ref('stem_kpi_tcm_stg') }}
    union
    select trainer_key from {{ ref('stem_kpi_clubs_stg') }}
    union
    select trainer_key from {{ ref('stem_kpi_club_activities_stg') }}
    union
    select trainer_key from {{ ref('stem_kpi_teacher_led_classes_stg') }}
    union
    select trainer_key from {{ ref('stem_kpi_scholarships_stg') }}
),

kindkart_keys as (
    select
        trainer_id,
        trainer_key,
        regexp_replace(translate(trainer_key, 'gaeiouhy', 'k'), '(.)\1+', '\1', 'g') as sound_key
    from kindkart_trainers
),

sheet_keys as (
    select
        trainer_key,
        regexp_replace(translate(trainer_key, 'gaeiouhy', 'k'), '(.)\1+', '\1', 'g') as sound_key
    from sheet_names
    where trainer_key is not null
),

candidates as (
    select
        s.trainer_key,
        k.trainer_id,
        case
            when k.trainer_key = s.trainer_key then 1
            when length(s.sound_key) >= 3 and k.sound_key = s.sound_key then 2
            when
                length(s.trainer_key) >= 5
                and (starts_with(k.trainer_key, s.trainer_key) or starts_with(s.trainer_key, k.trainer_key))
                then 3
            when length(s.sound_key) >= 3 and starts_with(k.sound_key, s.sound_key) then 3
        end as match_step
    from sheet_keys as s
    cross join kindkart_keys as k
),

best_step as (
    select
        trainer_key,
        min(match_step) as match_step
    from candidates
    group by trainer_key
),

matches as (
    select
        b.trainer_key,
        b.match_step,
        count(c.trainer_id) as trainers_matched,
        min(c.trainer_id) as trainer_id
    from best_step as b
    left join candidates as c
        on b.trainer_key = c.trainer_key and b.match_step = c.match_step
    group by b.trainer_key, b.match_step
)

select
    trainer_key,
    case when trainers_matched = 1 then trainer_id end as trainer_id,
    case
        when trainers_matched = 0 then 'No match'
        when trainers_matched > 1 then 'Ambiguous'
        when match_step = 1 then 'Exact'
        when match_step = 2 then 'Sound'
        else 'Prefix'
    end as match_type
from matches
