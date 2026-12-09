-- ============================================================
-- DATA ENGINEERING - CAPSTONE REALTIME
-- MIGRACION 001 - CONSUMIDOR CONTINUO Y REFRESCO PERIODICO
-- ============================================================
-- Base de datos: lakehouse. Ejecutar como administrador.
--
-- Incremental, idempotente y no destructiva: solo crea objetos que faltan y
-- otorga permisos minimos. No borra, no reescribe datos y no recrea la vista.
--
-- Dos vias de aplicacion:
-- 1. Instalaciones nuevas: Compose la monta como
--    /docker-entrypoint-initdb.d/02_capstone_pipeline.sql (despues de
--    01_preentrega06.sql). Los scripts de init solo corren con el volumen vacio.
-- 2. Bases existentes (por ejemplo gen3): aplicar solo este archivo con psql
--    del contenedor, tras verificar el proyecto Compose. No re-ejecutar el init.
--
-- Requisitos de REFRESH MATERIALIZED VIEW CONCURRENTLY (PostgreSQL 16), ya
-- cubiertos por preentrega06.sql y comprobados por esta migracion:
-- - la vista debe estar poblada (WITH DATA);
-- - debe existir al menos un indice UNICO sobre columnas de la vista (sin
--   expresiones ni WHERE): idx_mv_transactions_unique (stream_name, transaction_id);
-- - quien refresca debe ser propietario (o heredar el rol propietario):
--   mv_refresh_app hereda mv_refresh_owner (INHERIT TRUE, SET FALSE).
-- ============================================================

BEGIN;

-- ============================================================
-- 1. PRECONDICIONES (falla sin modificar nada si no se cumplen)
-- ============================================================

DO $$
BEGIN
    IF to_regclass('analytics.mv_transactions') IS NULL THEN
        RAISE EXCEPTION 'Falta analytics.mv_transactions: aplicar primero preentrega06.sql';
    END IF;

    -- Indice unico exigido por REFRESH ... CONCURRENTLY.
    IF NOT EXISTS (
        SELECT 1
        FROM pg_index i
        WHERE i.indrelid = 'analytics.mv_transactions'::regclass
          AND i.indisunique
          AND i.indisvalid
          AND i.indpred IS NULL
          AND i.indexprs IS NULL
    ) THEN
        RAISE EXCEPTION 'mv_transactions no tiene un indice unico valido para refrescos CONCURRENTLY';
    END IF;

    IF (SELECT pg_get_userbyid(c.relowner)
        FROM pg_class c
        WHERE c.oid = 'analytics.mv_transactions'::regclass) <> 'mv_refresh_owner' THEN
        RAISE EXCEPTION 'mv_transactions debe pertenecer a mv_refresh_owner';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'mv_refresh_app')
       OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analytics_reader') THEN
        RAISE EXCEPTION 'Faltan los roles mv_refresh_app o analytics_reader';
    END IF;
END
$$;


-- ============================================================
-- 2. BITACORA DE REFRESCOS
-- ============================================================

-- Una fila por intento de refresco que llego a ejecutarse.
-- OK:     REFRESH, conteo e insercion en la MISMA transaccion; si cualquiera
--         falla, no queda una fila OK (un fallo nunca se registra como exito).
-- FAILED: se registra en una transaccion separada, despues del rollback.
-- Un intento omitido por otro refresco en curso no ejecuta REFRESH y no se
-- registra aqui (solo en el log del proceso).

CREATE TABLE IF NOT EXISTS analytics.mv_refresh_log (
    refresh_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    view_name TEXT NOT NULL DEFAULT 'analytics.mv_transactions',

    -- Reloj del servidor PostgreSQL (clock_timestamp), no del proceso cliente.
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,

    status TEXT NOT NULL,

    -- Filas de la vista y maximo arrival_timestamp despues del refresco (solo OK).
    -- Frescura de la vista al terminar = finished_at - max_arrival_timestamp.
    row_count BIGINT,
    max_arrival_timestamp TIMESTAMPTZ,

    -- Solo la clase de error y el SQLSTATE: nunca datos ni credenciales.
    error_class TEXT,
    sqlstate TEXT,

    CONSTRAINT ck_mv_refresh_log_status
        CHECK (status IN ('OK', 'FAILED')),

    CONSTRAINT ck_mv_refresh_log_interval
        CHECK (finished_at >= started_at),

    -- Una fila OK siempre trae su conteo y nunca un error;
    -- una fila FAILED siempre identifica el error y no trae conteo.
    CONSTRAINT ck_mv_refresh_log_outcome
        CHECK (
            (status = 'OK' AND row_count IS NOT NULL AND error_class IS NULL)
            OR
            (status = 'FAILED' AND error_class IS NOT NULL AND row_count IS NULL)
        )
);

-- Consultas de observabilidad: ultimos refrescos primero.
CREATE INDEX IF NOT EXISTS idx_mv_refresh_log_started
    ON analytics.mv_refresh_log (started_at DESC);

COMMENT ON TABLE analytics.mv_refresh_log IS
    'Capstone: bitacora de REFRESH MATERIALIZED VIEW CONCURRENTLY de mv_transactions (OK/FAILED).';


-- ============================================================
-- 3. PERMISOS MINIMOS
-- ============================================================

-- El servicio de refresco (mv_refresh_app) hereda mv_refresh_owner: solo puede
-- AGREGAR filas a la bitacora. Sin SELECT, UPDATE, DELETE ni TRUNCATE: no puede
-- alterar ni borrar refrescos anteriores. La columna identidad no requiere
-- permisos sobre su secuencia (comprobado en PostgreSQL 16).
GRANT INSERT ON analytics.mv_refresh_log TO mv_refresh_owner;

-- Observabilidad de solo lectura (refrescos y frescura); sin escritura.
GRANT SELECT ON analytics.mv_refresh_log TO analytics_reader;

-- El consumidor (ingestion_writer) no recibe permisos nuevos: ya puede insertar
-- en kinesis_events y kinesis_rejected_events y mantener kinesis_checkpoints.
-- Ingesta y refresco quedan en roles separados.

COMMIT;
