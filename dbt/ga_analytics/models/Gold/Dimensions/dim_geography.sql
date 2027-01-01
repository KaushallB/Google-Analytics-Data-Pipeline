{{ config(materialized='table') }}

SELECT DISTINCT
    GEOGRAPHY_KEY,
    CONTINENT,
    SUBCONTINENT,
    COUNTRY,
    REGION,
    METRO,
    CITY
FROM {{ ref('fct_sessions') }}
