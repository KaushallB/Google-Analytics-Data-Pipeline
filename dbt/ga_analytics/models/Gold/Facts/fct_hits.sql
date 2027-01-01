{{ config(
    materialized='incremental',
    unique_key=['SESSION_KEY', 'HIT_NUMBER'],
    incremental_strategy='merge',
    on_schema_change='sync_all_columns'
) }}

SELECT
    h.SESSION_KEY,
    h.VISITOR_ID,
    h.VISIT_ID,
    h.SESSION_DATE AS CALENDAR_DATE,
    h.HIT_NUMBER,
    h.HIT_TIME_MS,
    h.HIT_TYPE,
    h.IS_INTERACTION,
    h.IS_ENTRANCE,
    h.IS_EXIT,
    h.PAGE_HOSTNAME,
    h.PAGE_PATH,
    h.PAGE_TITLE,
    h.REFERER,
    h.EVENT_CATEGORY,
    h.EVENT_ACTION,
    h.EVENT_LABEL,
    h.EVENT_VALUE,
    h.ECOMMERCE_ACTION_TYPE,
    h.ECOMMERCE_ACTION_STEP,
    h.ECOMMERCE_ACTION_OPTION,
    h.TRANSACTION_ID,
    h.TRANSACTION_REVENUE,
    h.TRANSACTION_TAX,
    h.TRANSACTION_SHIPPING,
    h.CURRENCY_CODE,
    h.ECOMMERCE_ACTION_TYPE AS ACTION_TYPE_CODE,
    {{ generate_surrogate_key(['h.PAGE_HOSTNAME', 'h.PAGE_PATH']) }} AS PAGE_KEY,
    s.CHANNEL_KEY,
    s.DEVICE_KEY,
    s.GEOGRAPHY_KEY
FROM {{ ref('slv_hits') }} AS h
JOIN {{ ref('fct_sessions') }} AS s
    ON h.SESSION_KEY = s.SESSION_KEY
{% if is_incremental() %}
WHERE h.SESSION_DATE >= (
    SELECT COALESCE(MAX(CALENDAR_DATE), '1900-01-01'::DATE)
    FROM {{ this }}
)
{% endif %}
