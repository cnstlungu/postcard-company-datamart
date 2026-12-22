{{
config(
materialized = 'table'
)
}}


SELECT 
    product_key, 
    product_id AS original_product_id, 
    product_name, 
    geography_key, 
    product_price
FROM {{ref('staging_products')}}
