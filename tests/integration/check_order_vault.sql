-- Integration check for the two lab fixtures on a clean target or a rerun.
WITH bronze_keys AS (
    SELECT DISTINCT sha2(order_id, 256) AS order_hk, sha2(customer_id, 256) AS customer_hk
    FROM IDENTIFIER({{source_table}})
    WHERE batch_id IN ('orders_001', 'orders_002')
      AND _rescued_data IS NULL
      AND order_id IS NOT NULL
      AND customer_id IS NOT NULL
),
checks AS (
    SELECT 'hub_order' AS object_name, 7 AS expected, COUNT(*) AS actual
    FROM IDENTIFIER({{hub_order}}) AS h
    WHERE h.order_hk IN (SELECT order_hk FROM bronze_keys)
    UNION ALL
    SELECT 'hub_customer', 4, COUNT(*)
    FROM IDENTIFIER({{hub_customer}}) AS h
    WHERE h.customer_hk IN (SELECT customer_hk FROM bronze_keys)
    UNION ALL
    SELECT 'link_customer_order', 7, COUNT(*)
    FROM IDENTIFIER({{link_table}}) AS l
    INNER JOIN bronze_keys AS b
        ON l.order_hk = b.order_hk AND l.customer_hk = b.customer_hk
    UNION ALL
    SELECT 'sat_order', 8, COUNT(*)
    FROM IDENTIFIER({{sat_table}})
    WHERE batch_id IN ('orders_001', 'orders_002')
    UNION ALL
    SELECT 'ORD-005 history', 2, COUNT(*)
    FROM IDENTIFIER({{sat_table}})
    WHERE order_hk = sha2('ORD-005', 256)
      AND ((batch_id = 'orders_001' AND order_status = 'pending')
        OR (batch_id = 'orders_002' AND order_status = 'completed'))
    UNION ALL
    SELECT 'ORD-005 first observation', 1, COUNT(*)
    FROM IDENTIFIER({{hub_order}})
    WHERE order_id = 'ORD-005' AND endswith(record_src, '/orders_sample.csv')
)
SELECT object_name, expected, actual,
    CASE WHEN actual = expected THEN 'PASS'
        ELSE raise_error(concat('Silver check failed: ', object_name, ', expected=', expected, ', actual=', actual))
    END AS result
FROM checks
ORDER BY object_name;
