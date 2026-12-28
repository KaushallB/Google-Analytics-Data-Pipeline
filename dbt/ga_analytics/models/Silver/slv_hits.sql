SELECT
    MD5(CONCAT(RAW_DATA:fullVisitorId::VARCHAR, '-', RAW_DATA:visitId::VARCHAR, '-', RAW_DATA:date::VARCHAR)) AS SESSION_KEY,

    RAW_DATA:fullVisitorId::VARCHAR AS VISITOR_ID,
    RAW_DATA:visitId::NUMBER AS VISIT_ID,

    TO_DATE(RAW_DATA:date::VARCHAR, 'YYYYMMDD') AS SESSION_DATE,

    --hit information
    hit.value:hitNumber::NUMBER AS HIT_NUMBER,
    hit.value:time::NUMBER AS HIT_TIME,
    hit.value:type::VARCHAR AS HIT_TYPE,
    hit.value:isInteraction::BOOLEAN AS IS_INTERACTION,
    hit.value:isEntrance::BOOLEAN AS IS_ENTRANCE,
    hit.value:isExit::BOOLEAN AS IS_EXIT,

    --Page Information
    hit.value:page:hostname::VARCHAR AS PAGE_HOSTNAME,
    hit.value:page:pagePath::VARCHAR AS PAGE_PATH,
    hit.value:page:pageTitle::VARCHAR AS PAGE_TITLE,

    hit.value:referer::VARCHAR AS REFERER,

FROM {{ source('bronze', 'ga_session_raw') }},
LATERAL FLATTEN(INPUT => RAW_DATA: hits) AS HIT

