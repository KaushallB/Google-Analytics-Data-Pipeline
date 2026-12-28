{{ config(materialized = 'table') }}

SELECT
    SESSION_KEY,

    COUNT(DISTINCT TRANSACTION_ID) AS TOTAL_PURCHASES,

    TRUE AS HAS_PURCHASE

FROM {{ ref('fct_transactions') }}

GROUP BY SESSION_KEY