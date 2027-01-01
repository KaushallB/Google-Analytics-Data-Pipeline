{{ config(materialized='table') }}

SELECT
    COLUMN1 AS ACTION_TYPE_CODE,
    COLUMN2 AS ACTION_NAME
FROM (
    VALUES
        ('0', 'Unknown'),
        ('1', 'List click'),
        ('2', 'Product detail view'),
        ('3', 'Add to cart'),
        ('4', 'Remove from cart'),
        ('5', 'Checkout'),
        ('6', 'Purchase'),
        ('7', 'Refund'),
        ('8', 'Checkout option')
)
