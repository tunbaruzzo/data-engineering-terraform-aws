-- ============================================================
-- CAPSTONE - CONCILIACION HIBRIDA POR VENTANA Y TIPO (DuckDB)
-- ============================================================
-- Motor: DuckDB. NO ejecutar en PostgreSQL.
-- Ejecutada por app/reconcile_batch.py, que antes carga en tablas
-- temporales de DuckDB (en memoria, sin escribir en PostgreSQL ni
-- en Iceberg) las fuentes siguientes:
--
--   rc_pg       Rama analitica: analytics.mv_transactions leida con
--               duckdb_app en modo READ_ONLY. Una fila por transaccion
--               valida e idempotente (sin duplicados ni rechazados).
--               event_time TIMESTAMPTZ; amount DECIMAL(18,2) exacto.
--   rc_metrics  Rama historica: Iceberg lakehouse_db.transaction_metrics
--               (agregados de Flink por ventana tumbling de event time).
--               window_start/window_end TIMESTAMP sin zona = UTC;
--               total_amount DOUBLE.
--   rc_late     Iceberg lakehouse_db.late_events: eventos validos que
--               llegaron con su ventana ya cerrada por el watermark.
--               event_time TIMESTAMP sin zona = UTC; amount DOUBLE.
--   rc_expected Resultados esperados por ventana y tipo, derivados del
--               manifiesto del lote (vacia si no se informa manifiesto).
--   rc_excluded transaction_id excluidos de forma explicita (eventos de
--               avance temporal del lote).
--
-- Parametros:
--   $window_from     inicio INCLUSIVO del universo (TIMESTAMP UTC).
--   $window_to       fin EXCLUSIVO del universo (TIMESTAMP UTC). Debe ser
--                    <= al inicio de la primera ventana todavia abierta,
--                    para que solo se comparen ventanas cerradas por el
--                    watermark.
--   $window_seconds  tamano de la ventana tumbling de Flink (60).
--   $has_expected    TRUE si rc_expected contiene el lote esperado.
--
-- Regla de conciliacion (por ventana y tipo, en el universo):
--   PostgreSQL = transaction_metrics + late_events
-- PostgreSQL recibe todos los eventos validos, tambien los tardios.
-- Flink no agrega en una ventana ya emitida los eventos que llegan tras
-- su cierre: los desvia a late_events. Por eso los tardios se suman al
-- lado Iceberg; sin ellos, toda ventana con tardios difiere.
--
-- Importes: Iceberg guarda DOUBLE. Cada valor se redondea a centavos y
-- se convierte a DECIMAL(18,2) ANTES de sumar o restar; las diferencias
-- son DECIMAL exactos y nunca se comparan dos DOUBLE por igualdad.
-- Recomendacion productiva: DECIMAL(18,2) tambien en Iceberg.
-- ============================================================

WITH

-- 1. Rama PostgreSQL. La ventana se calcula como Flink: tumbling de
--    event time alineada al epoch, sobre el instante normalizado a UTC
--    (timezone('UTC', ...) convierte TIMESTAMPTZ en hora UTC sin zona).
pg_events AS (
    SELECT
        p.event_type,
        p.amount,
        make_timestamp(
            (epoch_us(timezone('UTC', p.event_time)) // ($window_seconds * 1000000))
            * ($window_seconds * 1000000)
        ) AS window_start
    FROM rc_pg AS p
    WHERE NOT EXISTS (
        SELECT 1 FROM rc_excluded AS x WHERE x.transaction_id = p.transaction_id
    )
),

pg_groups AS (
    SELECT window_start, event_type,
           count(*)    AS pg_count,
           sum(amount) AS pg_amount
    FROM pg_events
    WHERE window_start >= $window_from AND window_start < $window_to
    GROUP BY ALL
),

-- 2. Agregados de Flink en Iceberg. Puede haber mas de una fila por
--    grupo (por ejemplo, una reemision tras una recuperacion sin
--    exactly-once): se suman y se informa la cantidad de filas, de
--    modo que una duplicacion aparece como diferencia de conteo.
metrics_groups AS (
    SELECT
        window_start,
        event_type,
        count(*)                                           AS metrics_rows,
        sum(transaction_count)                             AS metrics_count,
        sum(CAST(round(total_amount, 2) AS DECIMAL(18, 2))) AS metrics_amount,
        -- Control de semantica: cada fila debe medir exactamente una ventana.
        bool_and(epoch_us(window_end) - epoch_us(window_start)
                 = $window_seconds * 1000000)              AS metrics_window_ok,
        -- Coherencia del promedio almacenado por Flink con su propia fila:
        -- average_amount = total_amount / transaction_count, a centavos.
        -- Una fila con conteo 0 o nulo es incoherente por definicion.
        bool_and(transaction_count > 0
                 AND CAST(round(average_amount, 2) AS DECIMAL(18, 2))
                     = CAST(round(total_amount / transaction_count, 2) AS DECIMAL(18, 2)))
                                                           AS metrics_avg_stored_ok
    FROM rc_metrics
    WHERE window_start >= $window_from AND window_start < $window_to
    GROUP BY ALL
),

-- 3. Eventos tardios: se asignan a la ventana de su event time (UTC).
late_groups AS (
    SELECT window_start, event_type,
           count(*)    AS late_count,
           sum(amount) AS late_amount
    FROM (
        SELECT
            l.event_type,
            CAST(round(l.amount, 2) AS DECIMAL(18, 2)) AS amount,
            make_timestamp(
                (epoch_us(l.event_time) // ($window_seconds * 1000000))
                * ($window_seconds * 1000000)
            ) AS window_start
        FROM rc_late AS l
        WHERE NOT EXISTS (
            SELECT 1 FROM rc_excluded AS x WHERE x.transaction_id = l.transaction_id
        )
    )
    WHERE window_start >= $window_from AND window_start < $window_to
    GROUP BY ALL
),

-- 4. Esperados del manifiesto, restringidos al mismo universo.
expected_groups AS (
    SELECT *
    FROM rc_expected
    WHERE window_start >= $window_from AND window_start < $window_to
),

-- 5. Universo de claves: UNION de las cuatro fuentes. No se usa
--    INNER JOIN, para que un grupo presente en una sola fuente (por
--    ejemplo, una ventana con solo tardios) no se descarte.
all_keys AS (
    SELECT window_start, event_type FROM pg_groups
    UNION
    SELECT window_start, event_type FROM metrics_groups
    UNION
    SELECT window_start, event_type FROM late_groups
    UNION
    SELECT window_start, event_type FROM expected_groups
),

joined AS (
    SELECT
        k.window_start,
        k.event_type,
        -- Indicadores de presencia, calculados ANTES de COALESCE.
        p.window_start IS NOT NULL AS in_pg,
        m.window_start IS NOT NULL AS in_metrics,
        l.window_start IS NOT NULL AS in_late,
        e.window_start IS NOT NULL AS in_expected,
        coalesce(p.pg_count, 0)                                 AS pg_count,
        coalesce(p.pg_amount, CAST(0 AS DECIMAL(18, 2)))        AS pg_amount,
        coalesce(m.metrics_count, 0)                            AS metrics_count,
        coalesce(m.metrics_amount, CAST(0 AS DECIMAL(18, 2)))   AS metrics_amount,
        coalesce(m.metrics_rows, 0)                             AS metrics_rows,
        coalesce(m.metrics_window_ok, TRUE)                     AS metrics_window_ok,
        coalesce(m.metrics_avg_stored_ok, TRUE)                 AS metrics_avg_stored_ok,
        coalesce(l.late_count, 0)                               AS late_count,
        coalesce(l.late_amount, CAST(0 AS DECIMAL(18, 2)))      AS late_amount,
        e.exp_pg_count, e.exp_pg_amount,
        e.exp_metrics_count, e.exp_metrics_amount,
        e.exp_late_count, e.exp_late_amount
    FROM all_keys AS k
    LEFT JOIN pg_groups       AS p USING (window_start, event_type)
    LEFT JOIN metrics_groups  AS m USING (window_start, event_type)
    LEFT JOIN late_groups     AS l USING (window_start, event_type)
    LEFT JOIN expected_groups AS e USING (window_start, event_type)
),

checked AS (
    SELECT
        *,
        -- Regla entre ramas (conteo e importe exacto en centavos).
        pg_count - metrics_count - late_count                          AS diff_count,
        CAST(pg_amount - metrics_amount - late_amount AS DECIMAL(18, 2)) AS diff_amount,
        -- Contra el lote esperado: un grupo inesperado (presente en las
        -- ramas pero ausente del manifiesto) o una ausencia inesperada
        -- fallan; una ausencia prevista (exp_*_count = 0) no falla.
        CASE WHEN NOT $has_expected THEN NULL
             ELSE in_expected
                  AND pg_count       = exp_pg_count
                  AND pg_amount      = exp_pg_amount
                  AND metrics_count  = exp_metrics_count
                  AND metrics_amount = exp_metrics_amount
                  AND late_count     = exp_late_count
                  AND late_amount    = exp_late_amount
        END AS expected_ok,
        -- Presencia: cada fuente debe tener el grupo si y solo si el
        -- manifiesto le asigna transacciones en ese grupo.
        CASE WHEN NOT $has_expected THEN NULL
             ELSE in_expected
                  AND in_pg      = (exp_pg_count > 0)
                  AND in_metrics = (exp_metrics_count > 0)
                  AND in_late    = (exp_late_count > 0)
        END AS presence_ok,
        -- Promedios PONDERADOS: siempre importe total / conteo total del
        -- grupo, nunca promedio de promedios (Iceberg puede tener varias
        -- filas por grupo y los tardios no estan en average_amount).
        -- Conteo 0 => promedio NULL (grupo ausente en esa fuente); se compara
        -- con IS NOT DISTINCT FROM para que NULL = NULL sea coherente.
        -- La division se hace en DOUBLE con importes DECIMAL exactos y se
        -- redondea a centavos con la misma expresion en todas las columnas.
        CASE WHEN pg_count > 0 THEN
             CAST(round(CAST(pg_amount AS DOUBLE) / pg_count, 2) AS DECIMAL(18, 2))
        END AS pg_avg,
        CASE WHEN metrics_count + late_count > 0 THEN
             CAST(round(CAST(metrics_amount + late_amount AS DOUBLE) / (metrics_count + late_count), 2)
                  AS DECIMAL(18, 2))
        END AS combined_avg,
        CASE WHEN exp_pg_count > 0 THEN
             CAST(round(CAST(exp_pg_amount AS DOUBLE) / exp_pg_count, 2) AS DECIMAL(18, 2))
        END AS exp_avg
    FROM joined
),

averaged AS (
    SELECT
        *,
        pg_avg IS NOT DISTINCT FROM combined_avg AS avg_branches_ok,
        CASE WHEN NOT $has_expected THEN NULL
             ELSE pg_avg IS NOT DISTINCT FROM exp_avg
        END AS avg_expected_ok
    FROM checked
)

SELECT
    strftime(window_start, '%Y-%m-%dT%H:%M:%SZ') AS window_start_utc,
    event_type,
    in_pg, in_metrics, in_late, in_expected,
    pg_count, pg_amount,
    metrics_count, metrics_amount, metrics_rows,
    late_count, late_amount,
    diff_count, diff_amount,
    exp_pg_count, exp_pg_amount,
    exp_metrics_count, exp_metrics_amount,
    exp_late_count, exp_late_amount,
    pg_avg, combined_avg, exp_avg,
    metrics_avg_stored_ok, avg_branches_ok, avg_expected_ok,
    expected_ok, presence_ok,
    -- MISMATCH: alguna regla de conteo, importe, promedio, presencia o
    -- esperado falla. SPLIT: todo coincide, pero Iceberg tiene mas de una
    -- fila para la misma ventana y tipo (agregado parcial). Ocurre, por
    -- ejemplo, si tras restaurar Flink llega un evento de una ventana ya
    -- emitida antes de que el watermark (no incluido en el checkpoint)
    -- vuelva a avanzar. Los totales siguen cuadrando, pero cada fila es
    -- parcial: no se informa OK. SPLIT detecta ese riesgo residual, no lo
    -- elimina. MISMATCH tiene precedencia; metrics_rows y el detalle
    -- conservan la cantidad de filas en ambos casos.
    CASE WHEN NOT (diff_count = 0 AND diff_amount = 0 AND metrics_window_ok
                   AND metrics_avg_stored_ok AND avg_branches_ok
                   AND coalesce(avg_expected_ok, TRUE)
                   AND coalesce(expected_ok, TRUE) AND coalesce(presence_ok, TRUE))
              THEN 'MISMATCH'
         WHEN metrics_rows > 1 THEN 'SPLIT'
         ELSE 'OK'
    END AS status,
    concat_ws(', ',
        CASE WHEN diff_count <> 0 THEN 'conteo entre ramas' END,
        CASE WHEN diff_amount <> 0 THEN 'importe entre ramas' END,
        CASE WHEN NOT metrics_window_ok THEN 'tamano de ventana Iceberg' END,
        CASE WHEN NOT metrics_avg_stored_ok THEN 'promedio almacenado Iceberg' END,
        CASE WHEN NOT avg_branches_ok THEN 'promedio entre ramas' END,
        CASE WHEN avg_expected_ok = FALSE THEN 'promedio esperado' END,
        CASE WHEN expected_ok = FALSE AND NOT in_expected THEN 'grupo no esperado' END,
        CASE WHEN expected_ok = FALSE AND in_expected THEN 'difiere del esperado' END,
        CASE WHEN presence_ok = FALSE AND in_expected THEN 'presencia inesperada o ausencia' END,
        CASE WHEN metrics_rows > 1
             THEN 'agregado parcial Iceberg (' || CAST(metrics_rows AS VARCHAR) || ' filas)' END
    ) AS detail
FROM averaged
ORDER BY window_start, event_type
