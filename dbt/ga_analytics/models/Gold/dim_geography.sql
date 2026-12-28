{{ config(materialized = 'table') }}

SELECT
    MD5(CONCAT_WS( '|',COALESCE(CONTINENT, ''),COALESCE(COUNTRY, ''),COALESCE(REGION, ''), COALESCE(CITY, ''))) AS GEOGRAPHY_KEY,

    CONTINENT,
    COUNTRY,
    REGION,
    CITY

FROM {{ ref('fct_sessions') }}

GROUP BY
    CONTINENT,
    COUNTRY,
    REGION,
    CITY
