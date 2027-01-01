{{ config(
    materialized='incremental',
    unique_key=['SESSION_KEY', 'TRANSACTION_ID'],
    incremental_strategy='merge',
    on_schema_change='sync_all_columns'
) }}

SELECT
    h.SESSION_KEY,
    h.VISITOR_ID,
    h.VISIT_ID,
    h.SESSION_DATE AS CALENDAR_DATE,
    h.TRANSACTION_ID,
    MAX(h.TRANSACTION_REVENUE) AS TRANSACTION_REVENUE,
    MAX(h.TRANSACTION_TAX) AS TRANSACTION_TAX,
    MAX(h.TRANSACTION_SHIPPING) AS TRANSACTION_SHIPPING,
    MAX(h.CURRENCY_CODE) AS CURRENCY_CODE,
    s.CHANNEL_KEY,
    s.DEVICE_KEY,
    s.GEOGRAPHY_KEY
FROM {{ ref('slv_hits') }} AS h
JOIN {{ ref('fct_sessions') }} AS s
    ON h.SESSION_KEY = s.SESSION_KEY
WHERE h.ECOMMERCE_ACTION_TYPE = '6'
  AND h.TRANSACTION_ID IS NOT NULL
{% if is_incremental() %}
  AND h.SESSION_DATE >= (
      SELECT COALESCE(MAX(CALENDAR_DATE), '1900-01-01'::DATE)
      FROM {{ this }}
  )
{% endif %}
GROUP BY
    h.SESSION_KEY,
    h.VISITOR_ID,
    h.VISIT_ID,
    h.SESSION_DATE,
    h.TRANSACTION_ID,
    s.CHANNEL_KEY,
    s.DEVICE_KEY,
    s.GEOGRAPHY_KEY
