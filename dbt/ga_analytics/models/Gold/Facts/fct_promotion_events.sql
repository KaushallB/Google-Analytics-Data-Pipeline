{{ config(materialized='table') }}

SELECT
    SESSION_KEY,
    VISITOR_ID,
    VISIT_ID,
    SESSION_DATE AS CALENDAR_DATE,
    HIT_NUMBER,

    PROMOTION_ID,
    PROMOTION_NAME,
    PROMOTION_CREATIVE,
    PROMOTION_POSITION

FROM {{ ref('slv_hit_promotions') }}