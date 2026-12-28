SELECT
    -- Session identifiers
    MD5(CONCAT(RAW_DATA:fullVisitorId::VARCHAR, '-', RAW_DATA:visitId::VARCHAR, '-', RAW_DATA:date::VARCHAR)) AS SESSION_KEY,

    RAW_DATA:fullVisitorId::VARCHAR AS VISITOR_ID,
    RAW_DATA:visitId::NUMBER AS VISIT_ID,
    TO_DATE(RAW_DATA:date::VARCHAR, 'YYYYMMDD') AS SESSION_DATE,

    --Hit Identifier
    hit.value:hitNumber::NUMBER AS HIT_NUMBER,

    --Product Information
    product.value:productSKU::VARCHAR AS PRODUCT_SKU,
    product.value:v2ProductName::VARCHAR AS PRODUCT_NAME,
    product.value:v2ProductCategory::VARCHAR AS PRODUCT_CATEGORY,
    product.value:productBrand::VARCHAR AS PRODUCT_BRAND,
    product.value:productVariant::VARCHAR AS PRODUCT_VARIANT,

    -- Product metrics
    product.value:productPrice::NUMBER AS PRODUCT_PRICE,
    product.value:productRevenue::NUMBER AS PRODUCT_REVENUE,
    product.value:productQuantity::NUMBER AS PRODUCT_QUANTITY,

    -- Product interaction flags
    product.value:isImpression::BOOLEAN AS IS_IMPRESSION,
    product.value:isClick::BOOLEAN AS IS_CLICK,

    -- Product list information
    product.value:productListName::VARCHAR AS PRODUCT_LIST_NAME,
    product.value:productListPosition::NUMBER AS PRODUCT_LIST_POSITION

FROM {{ source('bronze', 'ga_session_raw') }},
LATERAL FLATTEN(INPUT => RAW_DATA:hits) AS hit,
LATERAL FLATTEN(INPUT => hit.value:product) AS product