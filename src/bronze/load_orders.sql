INSERT INTO IDENTIFIER({{target_table}}) BY NAME
SELECT
    src.order_id,
    src.customer_id,
    src.order_status,
    src.order_date,
    src.order_total_vnd,
    src._rescued_data,
    {{source_file}} AS source_file,
    {{batch_id}} AS batch_id,
    current_timestamp() AS ingested_at
FROM read_files(
    {{source_file}},
    format => 'csv',
    header => true,
    schema => 'order_id STRING, customer_id STRING, order_date DATE, order_status STRING, order_total_vnd INT',
    mode => 'PERMISSIVE',
    rescuedDataColumn => '_rescued_data'
) AS src
WHERE NOT EXISTS (
    SELECT 1
    FROM IDENTIFIER({{target_table}}) AS target
    WHERE target.batch_id = {{batch_id}}
);
