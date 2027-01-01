{#
    Helpers for the STEM KPI dashboard models (models/*/STEM_KPI).

    HOW TO ADD NEXT YEAR'S GOOGLE SHEETS
      1. Connect the new sheets in Dalgo to a NEW schema (never overwrite the old one).
      2. Declare that schema as a source in models/staging/sources.yml.
      3. Add one entry to stem_kpi_sheet_registry() below.
    Every staging model then reads both years. No other model changes.

    HOW TO MOVE A KPI FROM A SHEET TO KINDKART
      Replace that KPI's block in models/prod/STEM_KPI/stem_kpi_facts_prd.sql with one that reads
      the mis_* models. The scorecard and dashboard keep working unchanged.
#}


{#
    One entry per financial year of sheets.
      fy_start_year     2026 = FY 2026-27, the year the sheets are for
      source            source name in sources.yml
      tables            dataset name used by the staging models -> table in that source
      undated_rows_fy   only for sheets with no date column whose rows belong to another year
                        than fy_start_year. On 2027-01-01 the "2026-27" teacher champion sheet
                        still held last year's scores, row for row. DELETE that line once the team
                        has entered 2026-27 scores, or add a "Scoring Period" column to the sheet
                        (e.g. Q3 2026-27), which is read automatically.
#}
{% macro stem_kpi_sheet_registry() %}
    {{ return([
        {
            'fy_start_year': 2026,
            'source': 'stem_gsheet_fy26_27',
            'undated_rows_fy': {'teacher_champions': 2025},
            'tables': {
                'teachers_count': 'Techers',
                'teacher_champions': 'Champions',
                'tcm': 'TCM',
                'adv_exposure': 'Exposure',
                'volunteers': 'Interns_Volunteer_Tracker',
                'clubs': 'List_of_Clubs',
                'club_activities': 'List_of_Activities_conducted_by_STEM_Clubs',
                'teacher_led_classes': 'Session_Details',
                'scholarships': 'Scholarship_Students_Details'
            }
        }
    ]) }}
{% endmacro %}


{#
    All rows of one sheet dataset across every registered year, as
      sheet_fy_start_year, undated_fy_start_year, extracted_at, row_data

    row_data is a jsonb object of the sheet's columns with the header reduced to lower-case
    letters and digits ("No_of_Children_attended" -> 'noofchildrenattended') and
    each value trimmed, blank -> NULL. Sheets from different years, or synced by different
    connector versions, therefore line up even when header spacing or case differs, and a
    missing column reads as NULL instead of failing the run.
#}
{% macro stem_kpi_sheet_rows(dataset) %}
    {%- for sheet in stem_kpi_sheet_registry() if dataset in sheet['tables'] %}
        {%- if not loop.first %}
        union all
        {%- endif %}
        select
            {{ sheet['fy_start_year'] }} as sheet_fy_start_year,
            {{ sheet.get('undated_rows_fy', {}).get(dataset, sheet['fy_start_year']) }} as undated_fy_start_year,
            t._airbyte_extracted_at as extracted_at,
            (
                select
                    jsonb_object_agg(
                        regexp_replace(lower(e.key), '[^a-z0-9]', '', 'g'),
                        nullif(btrim(e.value, E' \t\r\n\u00a0'), '')
                    )
                from jsonb_each_text(to_jsonb(t)) as e
                where e.key not like '\_airbyte%'
            ) as row_data
        from {{ source(sheet['source'], sheet['tables'][dataset]) }} as t
    {%- endfor %}
{% endmacro %}


{# Free text on one line with single spaces; blank -> NULL #}
{% macro stem_kpi_text(col) %}
nullif(btrim(regexp_replace({{ col }}, '\s+', ' ', 'g')), '')
{% endmacro %}


{# Whole number or NULL #}
{% macro stem_kpi_int(col) %}
case when {{ col }} ~ '^\d{1,9}$' then ({{ col }})::integer end
{% endmacro %}


{# Number (decimals allowed) or NULL #}
{% macro stem_kpi_num(col) %}
case when {{ col }} ~ '^-?\d+(\.\d+)?$' then ({{ col }})::numeric end
{% endmacro %}


{# One spelling per donor across Kindkart and the sheets. FCA became Stellantis in 2021. #}
{% macro stem_kpi_donor(col) %}
case
    when {{ col }} is null then null
    when {{ col }} ~* 'verizon' then 'Verizon'
    when {{ col }} ~* 'qualcomm' then 'Qualcomm'
    when {{ col }} ~* '^\s*fca|stellant' then 'FCA (Stellantis)'
    when {{ col }} ~* 'vestas' then 'Vestas'
    when {{ col }} ~* 'kone' then 'Kone'
    when {{ col }} ~* 'ford' then 'Ford'
    when {{ col }} ~* 'tec(h)?nicas' then 'Tecnicas'
    when {{ col }} ~* 'first\s*source' then 'Firstsource'
    else initcap(btrim({{ col }}))
end
{% endmacro %}


{#
    One spelling per district across Kindkart keys and the sheets, including the towns the sheets
    use in place of a district. 'District' is a header typed into a data row.
#}
{% macro stem_kpi_district(col) %}
case
    when {{ col }} is null or lower(btrim({{ col }})) = 'district' then null
    when {{ col }} ~* 'ma?hab|mehab|mehbub' then 'Mahabubnagar'
    when {{ col }} ~* 'rang|ranag' then 'Rangareddy'
    when {{ col }} ~* 'anek' then 'Anekal'
    when {{ col }} ~* 'krish|hosur' then 'Krishnagiri'
    when {{ col }} ~* 'chenga?l|chengle' then 'Chengalpattu'
    when {{ col }} ~* 'chennai' then 'Chennai'
    when {{ col }} ~* 'kanch|kancee' then 'Kanchipuram'
    when {{ col }} ~* 'thiruvall|tiruvall|kadamb' then 'Thiruvallur'
    when {{ col }} ~* 'coimb' then 'Coimbatore'
    when {{ col }} ~* 'tiruch|trich' then 'Tiruchirappalli'
    else initcap(btrim(replace({{ col }}, '_', ' ')))
end
{% endmacro %}


{# One spelling per manager. Where a cell names two managers, the first one is used. #}
{% macro stem_kpi_manager(col) %}
case
    when {{ col }} is null then null
    when {{ col }} ~* '^\s*akshay' then 'Akshay'
    when {{ col }} ~* '^\s*uma' then 'Uma'
    when {{ col }} ~* '^\s*shanthi' then 'Shanthi'
    when {{ col }} ~* '^\s*(b\s+)?shivani' then 'Shivani'
    when {{ col }} ~* '^\s*(shivangi|sn\s*$)' then 'Shivangi Nigam'
    when {{ col }} ~* '^\s*rajendra' then 'Rajendra Babu'
    when {{ col }} ~* '^\s*sneha' then 'Sneha'
    else initcap(btrim({{ col }}))
end
{% endmacro %}


{#
    School name as a comparison key, so spelling variants of one school count once:
    "CHS-Erukanchery" = "CHS, Erukkenchery", "Chennai High School, Adyar" = "CHS Adyar".
    Abbreviations are expanded, then only consonants and digits are kept, with g = k, m = n and
    double letters as one. For matching only, never for display.
#}
{% macro stem_kpi_school_key(col) %}
regexp_replace(
    translate(
        regexp_replace(
            regexp_replace(
                regexp_replace(
                    regexp_replace(
                        regexp_replace(
                            regexp_replace(
                                regexp_replace(
                                    lower({{ col }}), '\mgovt\M|\mgovernement\M|\mgovernemnt\M', 'government', 'g'
                                ),
                                '\mghss\M', 'government higher secondary school', 'g'
                            ),
                            '\mghs\M', 'government high school', 'g'
                        ),
                        '\mchss\M', 'chennai higher secondary school', 'g'
                    ),
                    '\mchs\M', 'chennai high school', 'g'
                ),
                '\mhr\M[\s.]*\msec\M', 'higher secondary', 'g'
            ),
            '[^a-z0-9]', '', 'g'
        ),
        'gmaeiouhy', 'kn'
    ),
    '(.)\1+', '\1', 'g'
)
{% endmacro %}


{#
    Trainer name as a comparison key: first person named in the cell, letters only, initials
    dropped ("Shobanrani A S / Durairaj R" -> 'shobanrani').
#}
{% macro stem_kpi_trainer_key(col) %}
nullif(
    regexp_replace(
        regexp_replace(
            split_part(regexp_replace(lower({{ col }}), '[\n&/,]+', '|', 'g'), '|', 1),
            '[^a-z]+', ' ', 'g'
        ),
        '\m[a-z]{1,2}\M|\s', '', 'g'
    ),
    ''
)
{% endmacro %}
