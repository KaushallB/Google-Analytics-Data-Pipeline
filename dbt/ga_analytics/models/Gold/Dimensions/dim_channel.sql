{{ config(materialized = 'table') }}

SELECT DISTINCT
    CHANNEL_KEY,
    CHANNEL_GROUPING,
    TRAFFIC_SOURCE AS SOURCE,
    TRAFFIC_MEDIUM AS MEDIUM,
    CAMPAIGN,
    KEYWORD,
    AD_CONTENT,
    LOWER(TRAFFIC_MEDIUM) IN ('cpc', 'ppc', 'paidsearch', 'display', 'cpm')
        AS IS_PAID
FROM {{ ref('fct_sessions') }}