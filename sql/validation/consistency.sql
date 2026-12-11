
WITH params AS (

    SELECT
        CAST(? AS TIMESTAMP) AS start_time,
        CAST(? AS TIMESTAMP) AS end_time

),

hot_events AS (

    SELECT *
    FROM postgres_query(
        'pg',
        'SELECT
            event_type,
            amount,
            event_time AT TIME ZONE ''UTC'' AS event_time_utc
         FROM analytics.mv_transactions'
    )

),

hot_metrics AS (

    SELECT
        DATE_TRUNC('minute', event_time_utc) AS window_start,

        DATE_TRUNC('minute', event_time_utc)
            + INTERVAL '60 seconds' AS window_end,

        event_type,
        COUNT(*) AS transaction_count,
        SUM(amount) AS total_amount,
        AVG(amount) AS average_amount

    FROM hot_events
    CROSS JOIN params

    WHERE event_time_utc >= start_time
      AND event_time_utc < end_time

    GROUP BY 1, 2, 3

),

historical_metrics AS (

    SELECT
        window_start,
        window_end,
        event_type,
        transaction_count,
        total_amount,
        average_amount

    FROM iceberg_scan(?)
    CROSS JOIN params

    WHERE window_start = start_time
      AND window_end = end_time

)

SELECT
    COALESCE(h.event_type, c.event_type) AS event_type,

    h.transaction_count AS historical_count,
    c.transaction_count AS hot_count,

    h.total_amount AS historical_total,
    c.total_amount AS hot_total,

    h.average_amount AS historical_avg,
    c.average_amount AS hot_avg,

    CASE
        WHEN h.event_type IS NULL
            THEN 'MISSING_HISTORICAL'

        WHEN c.event_type IS NULL
            THEN 'MISSING_HOT'

        WHEN h.transaction_count = c.transaction_count

         AND ABS(h.total_amount - c.total_amount) < 0.000001

         AND ABS(h.average_amount - c.average_amount) < 0.000001

            THEN 'OK'

        ELSE 'MISMATCH'

    END AS consistency_status

FROM historical_metrics h

FULL OUTER JOIN hot_metrics c

    ON h.window_start = c.window_start
   AND h.window_end = c.window_end
   AND h.event_type = c.event_type

ORDER BY event_type
