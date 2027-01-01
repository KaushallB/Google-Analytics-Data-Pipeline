{{ config(
    materialized='incremental',
    unique_key='SESSION_KEY',
    incremental_strategy='merge',
    on_schema_change='sync_all_columns'
) }}

SELECT
    SESSION_KEY,
    VISITOR_ID,
    VISIT_ID,
    SESSION_DATE AS CALENDAR_DATE,
    SESSION_START_UTC,
    CHANNEL_GROUPING,
    TRAFFIC_SOURCE,
    TRAFFIC_MEDIUM,
    CAMPAIGN,
    KEYWORD,
    AD_CONTENT,
    BROWSER,
    DEVICE_CATEGORY,
    OPERATING_SYSTEM,
    IS_MOBILE,
    CITY,
    CONTINENT,
    SUBCONTINENT,
    REGION,
    COUNTRY,
    METRO,
    VISITS,
    HITS,
    PAGEVIEWS,
    BOUNCES,
    TIME_ON_SITE,
    TRANSACTION_COUNT,
    TOTAL_REVENUE,
    COALESCE(BOUNCES, 0) > 0 AS IS_BOUNCED,
    {{ generate_surrogate_key([
        'CHANNEL_GROUPING',
        'TRAFFIC_SOURCE',
        'TRAFFIC_MEDIUM',
        'CAMPAIGN',
        'KEYWORD',
        'AD_CONTENT'
    ]) }} AS CHANNEL_KEY,
    {{ generate_surrogate_key([
        'DEVICE_CATEGORY',
        'BROWSER',
        'OPERATING_SYSTEM',
        'IS_MOBILE'
    ]) }} AS DEVICE_KEY,
    {{ generate_surrogate_key([
        'CONTINENT',
        'SUBCONTINENT',
        'COUNTRY',
        'REGION',
        'METRO',
        'CITY'
    ]) }} AS GEOGRAPHY_KEY
FROM {{ ref('slv_session') }}
{% if is_incremental() %}
WHERE SESSION_DATE >= (
    SELECT COALESCE(MAX(CALENDAR_DATE), '1900-01-01'::DATE)
    FROM {{ this }}
)
{% endif %}

