{{ config(
    materialized='incremental',
    unique_key=['SESSION_KEY', 'HIT_NUMBER', 'PRODUCT_POSITION'],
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
    PRODUCT.INDEX::NUMBER AS PRODUCT_POSITION,
    CASE
        WHEN HIT.VALUE:eCommerceAction:action_type::VARCHAR
            IN ('0', '1', '2', '3', '4', '5', '6', '7', '8')
        THEN HIT.VALUE:eCommerceAction:action_type::VARCHAR
        ELSE '0'
    END AS ECOMMERCE_ACTION_TYPE,
    {{ null_validation('PRODUCT.VALUE:productSKU::VARCHAR') }} AS PRODUCT_SKU,
    {{ null_validation('PRODUCT.VALUE:v2ProductName::VARCHAR') }} AS PRODUCT_NAME,
    {{ null_validation('PRODUCT.VALUE:v2ProductCategory::VARCHAR') }}
        AS PRODUCT_CATEGORY,
    {{ null_validation('PRODUCT.VALUE:productBrand::VARCHAR') }} AS PRODUCT_BRAND,
    {{ null_validation('PRODUCT.VALUE:productVariant::VARCHAR') }} AS PRODUCT_VARIANT,
    PRODUCT.VALUE:productPrice::NUMBER(38, 0) / 1000000.0 AS PRODUCT_PRICE,
    PRODUCT.VALUE:productRevenue::NUMBER(38, 0) / 1000000.0 AS PRODUCT_REVENUE,
    PRODUCT.VALUE:productQuantity::NUMBER AS PRODUCT_QUANTITY,
    COALESCE(PRODUCT.VALUE:isImpression::BOOLEAN, FALSE) AS IS_IMPRESSION,
    COALESCE(PRODUCT.VALUE:isClick::BOOLEAN, FALSE) AS IS_CLICK,
    {{ null_validation('PRODUCT.VALUE:productListName::VARCHAR') }}  AS PRODUCT_LIST_NAME,
    PRODUCT.VALUE:productListPosition::NUMBER AS PRODUCT_LIST_POSITION
FROM {{ source('bronze', 'ga_sessions_raw') }},
LATERAL FLATTEN(INPUT => RAW_DATA:hits) AS HIT,
LATERAL FLATTEN(INPUT => HIT.VALUE:product) AS PRODUCT
