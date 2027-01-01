{{ config(
    materialized='incremental',
    unique_key=['SESSION_KEY', 'HIT_NUMBER', 'PROMOTION_POSITION_INDEX'],
    incremental_strategy='merge',
    on_schema_change='sync_all_columns'
) }}

SELECT
    p.SESSION_KEY,
    p.VISITOR_ID,
    p.VISIT_ID,
    p.SESSION_DATE AS CALENDAR_DATE,
    p.HIT_NUMBER,
    p.PROMOTION_POSITION_INDEX,
    p.PROMOTION_ID,
    p.PROMOTION_NAME,
    p.PROMOTION_CREATIVE,
    p.PROMOTION_POSITION,
    s.CHANNEL_KEY,
    s.DEVICE_KEY,
    s.GEOGRAPHY_KEY
FROM {{ ref('slv_hit_promotions') }} AS p
JOIN {{ ref('fct_sessions') }} AS s
    ON p.SESSION_KEY = s.SESSION_KEY
{% if is_incremental() %}
WHERE p.SESSION_DATE >= (
    SELECT COALESCE(MAX(CALENDAR_DATE), '1900-01-01'::DATE)
    FROM {{ this }}
)
{% endif %}
