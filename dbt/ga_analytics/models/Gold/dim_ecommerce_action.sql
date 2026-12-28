{{ config(materialized = 'table') }}

SELECT DISTINCT
    ECOMMERCE_ACTION_TYPE AS ACTION_TYPE_CODE,

    CASE ECOMMERCE_ACTION_TYPE
        WHEN '0' THEN 'Unknown'
        WHEN '1' THEN 'Click through of product lists'
        WHEN '2' THEN 'Product detail views'
        WHEN '3' THEN 'Add products to cart'
        WHEN '4' THEN 'Remove products from cart'
        WHEN '5' THEN 'Checkout'
        WHEN '6' THEN 'Completed purchase'
        WHEN '7' THEN 'Refund'
        WHEN '8' THEN 'Checkout options'
        ELSE 'Other'
    END AS ACTION_NAME

FROM {{ ref('fct_hits') }}
WHERE ECOMMERCE_ACTION_TYPE IS NOT NULL