CREATE TABLE IF NOT EXISTS IDENTIFIER({{target_table}}) (
    order_id STRING,
    customer_id STRING,
    order_status STRING,
    order_date DATE,
    order_total_vnd INT,
    _rescued_data STRING,
    source_file STRING,
    batch_id STRING,
    ingested_at TIMESTAMP
)
USING DELTA;
