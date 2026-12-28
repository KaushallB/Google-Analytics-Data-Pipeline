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

    -- Event Information
    hit.value:eventInfo:eventCategory::VARCHAR AS EVENT_CATEGORY,
    hit.value:eventInfo:eventAction::VARCHAR AS EVENT_ACTION,
    hit.value:eventInfo:eventLabel::VARCHAR AS EVENT_LABEL,
    hit.value:eventInfo:eventValue::VARCHAR AS EVENT_VALUE,

    -- Ecommerce action information
    hit.value:eCommerceAction:action_type::VARCHAR AS ECOMMERCE_ACTION_TYPE,
    hit.value:eCommerceAction:step::NUMBER AS ECOMMERCE_ACTION_STEP,
    hit.value:eCommerceAction:option::VARCHAR AS ECOMMERCE_ACTION_OPTION,

        -- Transaction information
    hit.value:transaction:transactionId::VARCHAR AS TRANSACTION_ID,
    hit.value:transaction:transactionRevenue::NUMBER AS TRANSACTION_REVENUE,
    hit.value:transaction:transactionTax::NUMBER AS TRANSACTION_TAX,
    hit.value:transaction:transactionShipping::NUMBER AS TRANSACTION_SHIPPING,
    hit.value:transaction:affiliation::VARCHAR AS AFFILIATION,
    hit.value:transaction:currencyCode::VARCHAR AS CURRENCY_CODE,

        -- Social information
    hit.value:social:hasSocialSourceReferral::VARCHAR AS HAS_SOCIAL_SOURCE_REFERRAL,
    hit.value:social:socialInteractionNetworkAction::VARCHAR AS SOCIAL_INTERACTION_NETWORK_ACTION,
    hit.value:social:socialNetwork::VARCHAR AS SOCIAL_NETWORK,


FROM {{ source('bronze', 'ga_session_raw') }},
LATERAL FLATTEN(INPUT => RAW_DATA: hits) AS HIT

