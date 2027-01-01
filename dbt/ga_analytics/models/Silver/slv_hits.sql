{{ config(
    materialized='incremental',
    unique_key=['SESSION_KEY', 'HIT_NUMBER'],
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
    HIT.VALUE:time::NUMBER AS HIT_TIME_MS,
    HIT.VALUE:type::VARCHAR AS HIT_TYPE,
    HIT.VALUE:isInteraction::BOOLEAN AS IS_INTERACTION,
    HIT.VALUE:isEntrance::BOOLEAN AS IS_ENTRANCE,
    HIT.VALUE:isExit::BOOLEAN AS IS_EXIT,
    {{ null_validation('HIT.VALUE:page:hostname::VARCHAR') }} AS PAGE_HOSTNAME,
    {{ null_validation('HIT.VALUE:page:pagePath::VARCHAR') }} AS PAGE_PATH,
    {{ null_validation('HIT.VALUE:page:pageTitle::VARCHAR') }} AS PAGE_TITLE,
    {{ null_validation('HIT.VALUE:referer::VARCHAR') }} AS REFERER,
    HIT.VALUE:eventInfo:eventCategory::VARCHAR AS EVENT_CATEGORY,
    HIT.VALUE:eventInfo:eventAction::VARCHAR AS EVENT_ACTION,
    HIT.VALUE:eventInfo:eventLabel::VARCHAR AS EVENT_LABEL,
    HIT.VALUE:eventInfo:eventValue::NUMBER AS EVENT_VALUE,
    CASE
        WHEN HIT.VALUE:eCommerceAction:action_type::VARCHAR
            IN ('0', '1', '2', '3', '4', '5', '6', '7', '8')
        THEN HIT.VALUE:eCommerceAction:action_type::VARCHAR
        ELSE '0'
    END AS ECOMMERCE_ACTION_TYPE,
    HIT.VALUE:eCommerceAction:step::NUMBER AS ECOMMERCE_ACTION_STEP,
    HIT.VALUE:eCommerceAction:option::VARCHAR AS ECOMMERCE_ACTION_OPTION,
    HIT.VALUE:transaction:transactionId::VARCHAR AS TRANSACTION_ID,
    HIT.VALUE:transaction:transactionRevenue::NUMBER(38, 0) / 1000000.0 AS TRANSACTION_REVENUE,
    HIT.VALUE:transaction:transactionTax::NUMBER(38, 0) / 1000000.0 AS TRANSACTION_TAX,
    HIT.VALUE:transaction:transactionShipping::NUMBER(38, 0) / 1000000.0 AS TRANSACTION_SHIPPING,
    {{ null_validation('HIT.VALUE:transaction:currencyCode::VARCHAR') }} AS CURRENCY_CODE,
    HIT.VALUE:social:hasSocialSourceReferral::BOOLEAN AS HAS_SOCIAL_SOURCE_REFERRAL,
    HIT.VALUE:social:socialInteractionNetworkAction::VARCHAR   AS SOCIAL_INTERACTION_NETWORK_ACTION,
    HIT.VALUE:social:socialNetwork::VARCHAR AS SOCIAL_NETWORK
FROM {{ source('bronze', 'ga_sessions_raw') }},
LATERAL FLATTEN(INPUT => RAW_DATA:hits) AS HIT
