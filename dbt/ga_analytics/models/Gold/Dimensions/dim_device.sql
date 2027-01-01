{{ config(materialized = 'table') }}

SELECT DISTINCT
    DEVICE_KEY,
    DEVICE_CATEGORY,
    BROWSER,
    OPERATING_SYSTEM,
    IS_MOBILE
FROM {{ ref('fct_sessions') }}