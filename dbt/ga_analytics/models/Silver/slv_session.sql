{{ config(
    materialized='incremental',
    unique_key='SESSION_KEY',
    incremental_strategy='merge',
    on_schema_change='sync_all_columns'
) }}

SELECT
    {{ generate_surrogate_key([
        'RAW_DATA:fullVisitorId::VARCHAR',
        'RAW_DATA:visitId::VARCHAR',
        'RAW_DATA:date::VARCHAR'
    ]) }} AS SESSION_KEY,
    RAW_DATA:fullVisitorId::VARCHAR AS VISITOR_ID,
    RAW_DATA:visitId::NUMBER AS VISIT_ID,
    SESSION_DATE,
    DATEADD(
        SECOND,
        RAW_DATA:visitStartTime::NUMBER,
        '1970-01-01'::TIMESTAMP_NTZ
    ) AS SESSION_START_UTC,
    {{ null_validation('RAW_DATA:channelGrouping::VARCHAR') }} AS CHANNEL_GROUPING,
    {{ null_validation('RAW_DATA:trafficSource:source::VARCHAR') }} AS TRAFFIC_SOURCE,
    {{ null_validation('RAW_DATA:trafficSource:medium::VARCHAR') }} AS TRAFFIC_MEDIUM,
    {{ null_validation('RAW_DATA:trafficSource:campaign::VARCHAR') }} AS CAMPAIGN,
    {{ null_validation('RAW_DATA:trafficSource:keyword::VARCHAR') }} AS KEYWORD,
    {{ null_validation('RAW_DATA:trafficSource:adContent::VARCHAR') }} AS AD_CONTENT,
    {{ null_validation('RAW_DATA:device:browser::VARCHAR') }} AS BROWSER,
    {{ null_validation('RAW_DATA:device:deviceCategory::VARCHAR') }} AS DEVICE_CATEGORY,
    {{ null_validation('RAW_DATA:device:operatingSystem::VARCHAR') }} AS OPERATING_SYSTEM,
    RAW_DATA:device:isMobile::BOOLEAN AS IS_MOBILE,
    {{ null_validation('RAW_DATA:geoNetwork:city::VARCHAR') }} AS CITY,
    {{ null_validation('RAW_DATA:geoNetwork:continent::VARCHAR') }} AS CONTINENT,
    {{ null_validation('RAW_DATA:geoNetwork:subContinent::VARCHAR') }} AS SUBCONTINENT,
    {{ null_validation('RAW_DATA:geoNetwork:country::VARCHAR') }} AS COUNTRY,
    {{ null_validation('RAW_DATA:geoNetwork:region::VARCHAR') }} AS REGION,
    {{ null_validation('RAW_DATA:geoNetwork:metro::VARCHAR') }} AS METRO,
    RAW_DATA:totals:visits::NUMBER AS VISITS,
    RAW_DATA:totals:hits::NUMBER AS HITS,
    RAW_DATA:totals:pageviews::NUMBER AS PAGEVIEWS,
    RAW_DATA:totals:bounces::NUMBER AS BOUNCES,
    RAW_DATA:totals:timeOnSite::NUMBER AS TIME_ON_SITE,
    RAW_DATA:totals:transactions::NUMBER AS TRANSACTION_COUNT,
    RAW_DATA:totals:totalTransactionRevenue::NUMBER(38, 0)  / 1000000.0 AS TOTAL_REVENUE
FROM {{ source('bronze', 'ga_sessions_raw') }}
