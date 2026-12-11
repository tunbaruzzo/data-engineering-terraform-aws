
    SELECT
        window_start,
        window_end,
        event_type,
        transaction_count,
        total_amount,
        average_amount
    FROM iceberg_scan(?)
    ORDER BY window_start, event_type
