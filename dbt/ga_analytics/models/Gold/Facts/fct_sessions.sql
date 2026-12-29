{{ config(materialized='table') }}

SELECT
    SESSION_KEY,
    VISITOR_ID,
    VISIT_ID,

    --Date
    SESSION_DATE AS CALENDAR_DATE,

    --Traffic INfo
    TRAFFIC_SOURCE,
    TRAFFIC_MEDIUM,
    CAMPAIGN,

    --Device Info
    BROWSER,
    DEVICE_CATEGORY,
    OPERATING_SYSTEM,
    IS_MOBILE,

    --Geographic Info
    CITY,
    REGION,
    COUNTRY,
    CONTINENT,

    --Session Metrics
    VISITS,
    HITS,
    PAGEVIEWS,
    BOUNCES,

    -- Business Metric
    CASE
        WHEN BOUNCES > 0 THEN TRUE
        ELSE FALSE
    END AS IS_BOUNCED,

    --Dimension Keys
    MD5(CONCAT_WS('|',
            COALESCE(TRAFFIC_SOURCE, ''),
            COALESCE(TRAFFIC_MEDIUM, ''),
            COALESCE(CAMPAIGN, '')
    )) AS CHANNEL_KEY,

    MD5( CONCAT_WS('|',
            COALESCE(DEVICE_CATEGORY, ''),
            COALESCE(BROWSER, ''),
            COALESCE(OPERATING_SYSTEM, ''),
            COALESCE(TO_VARCHAR(IS_MOBILE), '')
    )) AS DEVICE_KEY,

    MD5(CONCAT_WS('|',
            COALESCE(CONTINENT, ''),
            COALESCE(COUNTRY, ''),
            COALESCE(REGION, ''),
            COALESCE(CITY, '')
    )) AS GEOGRAPHY_KEY

FROM {{  ref('slv_session') }}

