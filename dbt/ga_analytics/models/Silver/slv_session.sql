SELECT
    -- unique as based on the bootcamp guidlines
    MD5(CONCAT(RAW_DATA:fullVisitorId::VARCHAR,'-',RAW_DATA:visitId::VARCHAR,'-',RAW_DATA:date::VARCHAR)) AS SESSION_KEY,

    -- Session Identifiers
    RAW_DATA:fullVisitorId::VARCHAR AS VISITOR_ID,
    RAW_DATA:visitId::NUMBER AS VISIT_ID,

    -- Session date
    TO_DATE(RAW_DATA:date::VARCHAR, 'YYYYMMDD') AS SESSION_DATE,

    --Traffic Source
    RAW_DATA:trafficSource:source::VARCHAR AS TRAFFIC_SOURCE,
    RAW_DATA:trafficSource:medium::VARCHAR AS TRAFFIC_MEDIUM,
    RAW_DATA:trafficSource:campaign::VARCHAR AS CAMPAIGN,

    --DEVICE INFORMATION
    RAW_DATA:device:browser::VARCHAR AS BROWSER,
    RAW_DATA:device:deviceCategory::VARCHAR AS DEVICE_CATEGORY,
    RAW_DATA:device:operatingSystem::VARCHAR AS OPERATING_SYSTEM,
    RAW_DATA:device:isMobile::BOOLEAN AS IS_MOBILE,

    --Geographic INfo
    RAW_DATA:geoNetwork:city::VARCHAR AS CITY,
    RAW_DATA:geoNetwork:continent::VARCHAR as CONTINENT,
    RAW_DATA:geoNetwork:country::VARCHAR as COUNTRY,
    RAW_DATA:geoNetwork:region::VARCHAR AS REGION,

    --Session Totals
    RAW_DATA:totals:visits::NUMBER AS VISITS,
    RAW_DATA:totals:hits::NUMBER AS HITS,
    RAW_DATA:totals:pageviews::NUMBER AS PAGEVIEWS,
    RAW_DATA:totals:bounces::NUMBER AS BOUNCES


FROM {{ source('bronze', 'ga_session_raw') }}
