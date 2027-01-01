{{ config(
  materialized='table',
  tags=["stem_kpi", "staging"]
) }}

-- Names for the donor and manager IDs in Kindkart, which syncs the IDs but not the names.
-- Worked out on 2027-01-01 by matching Kindkart schools and trainers to the STEM Google Sheets.
-- When a new donor or manager appears in Kindkart, add a row here; until then it shows as
-- "Name missing in Kindkart" and the unmapped-ID test warns.
-- TO DO: two donors are listed without a real name, so that the test warns only about NEW ones.
-- Replace 'Name missing in Kindkart' with the donor's name once known: 1587406f... funds 4
-- Thiruvallur schools, 57e20373... funds 2 Kanchipuram schools with no classes yet.
-- Replace this model once Kindkart's donor and user tables are synced.

select
    entity_type,
    kindkart_id,
    display_name
from (
    -- noqa: disable=LT02
    values
        ('donor', 'ecde853a-0dc5-435e-83e5-1d05adf97915', 'Verizon'),
        ('donor', 'bc80efc1-cd75-4fea-9bc2-e0ff4dc54a5b', 'Qualcomm'),
        ('donor', '331a37db-679c-44cf-92b1-c390d6aff20b', 'FCA (Stellantis)'),
        ('donor', '41d721a3-bb81-4878-8780-d6da67272ff1', 'Vestas'),
        ('donor', '236e284c-6fd9-433e-a4ad-fd8a82941dba', 'Ford'),
        ('donor', '25f9ec3d-06a4-4351-b59b-ddbd61251139', 'Kone'),
        ('donor', '1587406f-2dc2-4efa-99f3-180f44526254', 'Name missing in Kindkart'),
        ('donor', '57e20373-51b0-4a30-ad3f-d94526eda02d', 'Name missing in Kindkart'),
        ('manager', '7620b8c4-ca08-44e0-99be-141e37a51e5c', 'Shanthi'),
        ('manager', '42cd192a-5d61-4a42-b28d-91eaf7602066', 'Shivani'),
        ('manager', '8c05d85c-6a26-4008-90ea-3276dcd94594', 'Rajendra Babu'),
        ('manager', '0987ba8b-28f9-45a5-a99f-22e794c8ff57', 'Uma'),
        ('manager', '652072ff-65d6-4ee5-838f-47011abf4738', 'Akshay')
) as m (entity_type, kindkart_id, display_name)
-- noqa: enable=LT02
