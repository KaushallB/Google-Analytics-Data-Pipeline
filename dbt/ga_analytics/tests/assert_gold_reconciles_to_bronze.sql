WITH source_daily AS (
    SELECT
        SESSION_DATE AS CALENDAR_DATE,
        COUNT(*) AS SOURCE_SESSIONS,
        SUM(RAW_DATA:totals:transactions::NUMBER) AS SOURCE_TRANSACTIONS,
        SUM(RAW_DATA:totals:totalTransactionRevenue::NUMBER) / 1000000.0
            AS SOURCE_REVENUE
    FROM {{ source('bronze', 'ga_sessions_raw') }}
    WHERE RAW_DATA:totals:visits::NUMBER = 1
    GROUP BY SESSION_DATE
),
gold_daily AS (
    SELECT
        CALENDAR_DATE,
        COUNT(*) AS GOLD_SESSIONS,
        SUM(TRANSACTION_COUNT) AS GOLD_TRANSACTIONS,
        SUM(TOTAL_REVENUE) AS GOLD_REVENUE
    FROM {{ ref('fct_sessions') }}
    WHERE VISITS = 1
    GROUP BY CALENDAR_DATE
),
gold_transaction_daily AS (
    SELECT
        CALENDAR_DATE,
        COUNT(*) AS GOLD_TRANSACTION_ROWS
    FROM {{ ref('fct_transactions') }}
    GROUP BY CALENDAR_DATE
)
SELECT
    COALESCE(source_daily.CALENDAR_DATE, gold_daily.CALENDAR_DATE) AS CALENDAR_DATE,
    source_daily.SOURCE_SESSIONS,
    gold_daily.GOLD_SESSIONS,
    source_daily.SOURCE_TRANSACTIONS,
    gold_daily.GOLD_TRANSACTIONS,
    gold_transaction_daily.GOLD_TRANSACTION_ROWS,
    source_daily.SOURCE_REVENUE,
    gold_daily.GOLD_REVENUE
FROM source_daily
FULL OUTER JOIN gold_daily
    ON source_daily.CALENDAR_DATE = gold_daily.CALENDAR_DATE
LEFT JOIN gold_transaction_daily
    ON COALESCE(source_daily.CALENDAR_DATE, gold_daily.CALENDAR_DATE)
        = gold_transaction_daily.CALENDAR_DATE
WHERE COALESCE(source_daily.SOURCE_SESSIONS, 0)
        != COALESCE(gold_daily.GOLD_SESSIONS, 0)
   OR COALESCE(source_daily.SOURCE_TRANSACTIONS, 0)
        != COALESCE(gold_daily.GOLD_TRANSACTIONS, 0)
   OR COALESCE(source_daily.SOURCE_TRANSACTIONS, 0)
        != COALESCE(gold_transaction_daily.GOLD_TRANSACTION_ROWS, 0)
   OR ABS(COALESCE(source_daily.SOURCE_REVENUE, 0)
        - COALESCE(gold_daily.GOLD_REVENUE, 0)) > 0.000001
