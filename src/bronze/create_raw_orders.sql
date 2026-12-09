CREATE OR REPLACE TABLE retail_dev.bronze.raw_orders 

AS

SELECT
    src.order_id,
    src.customer_id,
    src.order_status,
    src.order_date,
    src.order_total_vnd,
    src._rescued_data,
    '/Volumes/retail_dev/bronze/landing/orders_sample.csv' AS source_file,
    'orders_002' AS batch_id,
    current_timestamp() AS ingested_at
FROM read_files(

    '/Volumes/retail_dev/bronze/landing/orders_sample.csv',
    format => 'csv',
    header => true,
    schema => 'order_id STRING, customer_id STRING, order_status STRING, order_date DATE, order_total_vnd INT',
    mode => 'PERMISSIVE',
    rescuedDataColumn => '_rescued_data'
) AS src
WHERE NOT EXISTS (
    SELECT 1
    FROM retail_dev.bronze.raw_orders AS target
    WHERE target.batch_id = 'orders_002'
);