{{ config(
    materialized='incremental',
    unique_key=['SESSION_KEY', 'HIT_NUMBER', 'PRODUCT_POSITION'],
    incremental_strategy='merge',
    on_schema_change='sync_all_columns'
) }}

SELECT
    p.SESSION_KEY,
    p.VISITOR_ID,
    p.VISIT_ID,
    p.SESSION_DATE AS CALENDAR_DATE,
    p.HIT_NUMBER,
    p.PRODUCT_POSITION,
    p.ECOMMERCE_ACTION_TYPE AS ACTION_TYPE_CODE,
    p.PRODUCT_SKU,
    p.PRODUCT_NAME,
    p.PRODUCT_CATEGORY,
    p.PRODUCT_BRAND,
    p.PRODUCT_VARIANT,
    p.PRODUCT_PRICE,
    p.PRODUCT_REVENUE,
    p.PRODUCT_QUANTITY,
    p.IS_IMPRESSION,
    p.IS_CLICK,
    p.PRODUCT_LIST_NAME,
    p.PRODUCT_LIST_POSITION,
    s.CHANNEL_KEY,
    s.DEVICE_KEY,
    s.GEOGRAPHY_KEY
FROM {{ ref('slv_hit_products') }} AS p
JOIN {{ ref('fct_sessions') }} AS s
    ON p.SESSION_KEY = s.SESSION_KEY
{% if is_incremental() %}
WHERE p.SESSION_DATE >= (
    SELECT COALESCE(MAX(CALENDAR_DATE), '1900-01-01'::DATE)
    FROM {{ this }}
)
{% endif %}
