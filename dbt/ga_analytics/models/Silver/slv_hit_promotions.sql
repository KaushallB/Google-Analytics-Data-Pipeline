{{ config(
    materialized='incremental',
    unique_key=['SESSION_KEY', 'HIT_NUMBER', 'PROMOTION_POSITION_INDEX'],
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
    HIT.VALUE:hitNumber::NUMBER AS HIT_NUMBER,
    PROMOTION.INDEX::NUMBER AS PROMOTION_POSITION_INDEX,
    {{ null_validation('PROMOTION.VALUE:promoId::VARCHAR') }} AS PROMOTION_ID,
    {{ null_validation('PROMOTION.VALUE:promoName::VARCHAR') }} AS PROMOTION_NAME,
    {{ null_validation('PROMOTION.VALUE:promoCreative::VARCHAR') }}  AS PROMOTION_CREATIVE,
    {{ null_validation('PROMOTION.VALUE:promoPosition::VARCHAR') }}  AS PROMOTION_POSITION
FROM {{ source('bronze', 'ga_sessions_raw') }},
LATERAL FLATTEN(INPUT => RAW_DATA:hits) AS HIT,
LATERAL FLATTEN(INPUT => HIT.VALUE:promotion) AS PROMOTION
