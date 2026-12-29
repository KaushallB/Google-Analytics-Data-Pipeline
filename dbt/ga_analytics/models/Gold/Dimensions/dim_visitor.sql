{{ config(materialized = 'table') }}

SELECT
    s.VISITOR_ID,

    MIN(s.SESSION_DATE) AS FIRST_SEEN_DATE,
    MAX(s.SESSION_DATE) AS LAST_SEEN_DATE,

    MIN_BY(
        s.TRAFFIC_SOURCE,
        s.SESSION_DATE
    )   AS FIRST_CHANNEL,

    COUNT(DISTINCT s.SESSION_KEY) AS LIFETIME_SESSIONS,

    CASE
        WHEN COUNT(DISTINCT t.TRANSACTION_ID) > 0
            THEN TRUE
        ELSE FALSE
    END AS IS_PURCHASER

FROM {{ ref('fct_sessions') }} s
LEFT JOIN {{ ref('fct_transactions') }} t
ON s.SESSION_KEY = t.SESSION_KEY

GROUP BY
    s.VISITOR_ID