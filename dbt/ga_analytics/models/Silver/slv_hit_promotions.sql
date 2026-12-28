SELECT
    -- Session identifiers
    MD5(CONCAT(
        RAW_DATA:fullVisitorId::VARCHAR, '-',RAW_DATA:visitId::VARCHAR, '-',RAW_DATA:date::VARCHAR)) AS SESSION_KEY,

    RAW_DATA:fullVisitorId::VARCHAR AS VISITOR_ID,
    RAW_DATA:visitId::NUMBER AS VISIT_ID,
    TO_DATE(RAW_DATA:date::VARCHAR, 'YYYYMMDD') AS SESSION_DATE,

    -- Hit identifier
    hit.value:hitNumber::NUMBER AS HIT_NUMBER,

    -- Promotion information
    promotion.value:promoId::VARCHAR AS PROMOTION_ID,
    promotion.value:promoName::VARCHAR AS PROMOTION_NAME,
    promotion.value:promoCreative::VARCHAR AS PROMOTION_CREATIVE,
    promotion.value:promoPosition::VARCHAR AS PROMOTION_POSITION

FROM {{ source('bronze', 'ga_session_raw') }},
LATERAL FLATTEN(INPUT => RAW_DATA:hits) AS hit,
LATERAL FLATTEN(INPUT => hit.value:promotion) AS promotion