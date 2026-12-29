{{ config(materialized = 'table') }}

SELECT
   MD5(CONCAT_WS('|',
            COALESCE(DEVICE_CATEGORY, ''),
            COALESCE(BROWSER, ''),
            COALESCE(OPERATING_SYSTEM, ''),
            COALESCE(TO_VARCHAR(IS_MOBILE), '')
   )) AS DEVICE_KEY,

    DEVICE_CATEGORY,
    BROWSER,
    OPERATING_SYSTEM,
    IS_MOBILE

FROM (
    SELECT DISTINCT
        DEVICE_CATEGORY,
        BROWSER,
        OPERATING_SYSTEM,
        IS_MOBILE
    FROM {{ ref('fct_sessions') }}
)