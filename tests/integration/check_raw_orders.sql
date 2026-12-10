-- Expected values come from the two CSV fixtures.
WITH manifest AS (
    SELECT *
    FROM VALUES
        ('orders_001', 6, 4, 840000),
        ('orders_002', 2, 2, 300000)
    AS expected(batch_id, expected_rows, expected_completed, expected_total_vnd)
),
observed AS (
    SELECT
        batch_id,
        COUNT(*) AS actual_rows,
        COUNT(DISTINCT order_id) AS actual_distinct_orders,
        COUNT_IF(order_status = 'completed') AS actual_completed,
        COALESCE(SUM(CASE WHEN order_status = 'completed' THEN order_total_vnd END), 0)
            AS actual_total_vnd,
        COUNT_IF(_rescued_data IS NOT NULL) AS rescued_rows
    FROM IDENTIFIER({{target_table}})
    WHERE batch_id IN (SELECT batch_id FROM manifest)
    GROUP BY batch_id
),
reconciled AS (
    SELECT
        m.*,
        COALESCE(o.actual_rows, 0) AS actual_rows,
        COALESCE(o.actual_distinct_orders, 0) AS actual_distinct_orders,
        COALESCE(o.actual_completed, 0) AS actual_completed,
        COALESCE(o.actual_total_vnd, 0) AS actual_total_vnd,
        COALESCE(o.rescued_rows, 0) AS rescued_rows
    FROM manifest AS m
    LEFT JOIN observed AS o ON m.batch_id = o.batch_id
)
SELECT
    batch_id,
    expected_rows,
    actual_rows,
    actual_distinct_orders,
    expected_completed,
    actual_completed,
    expected_total_vnd,
    actual_total_vnd,
    rescued_rows,
    CASE
        WHEN actual_rows = expected_rows
         AND actual_distinct_orders = expected_rows
         AND actual_completed = expected_completed
         AND actual_total_vnd = expected_total_vnd
         AND rescued_rows = 0
        THEN 'PASS'
        ELSE raise_error(concat(
            'Bronze reconciliation failed for ', batch_id,
            ': rows=', actual_rows, ', expected=', expected_rows,
            '; distinct orders=', actual_distinct_orders,
            '; completed=', actual_completed, ', expected=', expected_completed,
            '; total VND=', actual_total_vnd, ', expected=', expected_total_vnd,
            '; rescued rows=', rescued_rows
        ))
    END AS result
FROM reconciled
ORDER BY batch_id;
