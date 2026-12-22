{{
config(
materialized = 'table'
)
}}


SELECT 
    channel_key, 
    original_channel_id, 
    channel_name
FROM {{ref('staging_channels')}}
