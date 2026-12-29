{{ config(materialized = 'table') }}

SELECT DISTINCT
     MD5(CONCAT_WS('|',COALESCE(TRAFFIC_SOURCE, ''),COALESCE(TRAFFIC_MEDIUM, ''),COALESCE(CAMPAIGN, ''))) AS CHANNEL_KEY,
    TRAFFIC_SOURCE AS SOURCE,
    TRAFFIC_MEDIUM AS MEDIUM,
    CAMPAIGN,

    CASE
        WHEN LOWER(TRAFFIC_MEDIUM) IN ('cpc', 'ppc', 'paidsearch', 'display', 'cpm')
             THEN TRUE
        ELSE FALSE
    END AS IS_PAID

FROM {{ ref('fct_sessions') }}