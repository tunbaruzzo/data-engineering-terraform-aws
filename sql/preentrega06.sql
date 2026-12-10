-- ============================================================
-- PRE-ENTREGA 06 - DATA ENGINEERING
-- SCRIPT SQL CONSOLIDADO - POSTGRESQL 16
-- ============================================================
-- Base de datos: lakehouse
-- Usuario de ejecucion: postgres
-- Las credenciales se configuran por separado.
-- ============================================================
BEGIN;

-- SECCION 01 - INGESTA KINESIS Y CHECKPOINTS

-- ============================================================
-- PRE-ENTREGA 06 - POSTGRESQL
-- INGESTA KINESIS, IDEMPOTENCIA Y CHECKPOINTS
-- ============================================================

CREATE SCHEMA IF NOT EXISTS analytics;

-- ============================================================
-- 1. EVENTOS RECIBIDOS DESDE KINESIS
-- ============================================================

CREATE TABLE IF NOT EXISTS analytics.kinesis_events (
    stream_name TEXT NOT NULL,
    shard_id TEXT NOT NULL,
    sequence_number TEXT NOT NULL,
    transaction_id UUID NOT NULL,
    payload JSONB NOT NULL,

    -- Momento en que ocurrio la transaccion.
    event_time TIMESTAMPTZ NOT NULL,

    -- Momento aproximado de llegada a Kinesis.
    approximate_arrival_timestamp TIMESTAMPTZ NOT NULL,

    -- Momento de llegada a PostgreSQL.
    arrival_timestamp TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CONSTRAINT pk_kinesis_events
        PRIMARY KEY (stream_name, shard_id, sequence_number),

    CONSTRAINT uq_kinesis_transaction
        UNIQUE (stream_name, transaction_id),

    CONSTRAINT ck_kinesis_payload
        CHECK (jsonb_typeof(payload) = 'object')
);

-- ============================================================
-- 2. ULTIMA POSICION CONFIRMADA POR SHARD
-- ============================================================

CREATE TABLE IF NOT EXISTS analytics.kinesis_checkpoints (
    stream_name TEXT NOT NULL,
    shard_id TEXT NOT NULL,
    last_sequence_number TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (stream_name, shard_id)
);

-- ============================================================
-- 3. EVENTOS QUE NO SUPERARON LA VALIDACION
-- ============================================================

CREATE TABLE IF NOT EXISTS analytics.kinesis_rejected_events (
    stream_name TEXT NOT NULL,
    shard_id TEXT NOT NULL,
    sequence_number TEXT NOT NULL,
    raw_payload BYTEA NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (stream_name, shard_id, sequence_number)
);

-- SECCION 02 - ROLES Y MINIMO PRIVILEGIO

-- ============================================================
-- PRE-ENTREGA 06 - POSTGRESQL
-- ROLES Y PRINCIPIO DE MINIMO PRIVILEGIO
-- ============================================================

-- ============================================================
-- 1. CREACION DE ROLES
-- ============================================================

-- Crear roles NOLOGIN de forma reproducible.
-- Las cuentas de conexion se definiran posteriormente.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'ingestion_writer'
    ) THEN
        CREATE ROLE ingestion_writer NOLOGIN;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'analytics_reader'
    ) THEN
        CREATE ROLE analytics_reader NOLOGIN;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'duckdb_reader'
    ) THEN
        CREATE ROLE duckdb_reader NOLOGIN;
    END IF;
END
$$;


-- ============================================================
-- 2. SEGURIDAD DE LOS ESQUEMAS
-- ============================================================

-- Restringir el acceso general al catalogo JDBC de Iceberg.
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- Evitar accesos generales al esquema analitico.
REVOKE ALL ON SCHEMA analytics FROM PUBLIC;

-- Permitir acceso al esquema sin otorgar propiedad.
GRANT USAGE ON SCHEMA analytics
TO ingestion_writer, analytics_reader, duckdb_reader;


-- ============================================================
-- 3. PERMISOS DEL CONSUMIDOR KINESIS
-- ============================================================

-- Insertar eventos sin modificar los existentes.
GRANT INSERT
ON analytics.kinesis_events
TO ingestion_writer;

-- Registrar eventos rechazados.
GRANT INSERT
ON analytics.kinesis_rejected_events
TO ingestion_writer;

-- Consultar y mantener posiciones de lectura.
GRANT SELECT, INSERT, UPDATE
ON analytics.kinesis_checkpoints
TO ingestion_writer;


-- ============================================================
-- 4. PERMISOS ANALITICOS
-- ============================================================

-- analytics_reader recibira SELECT sobre la vista
-- materializada que construiremos posteriormente.
-- No otorgamos acceso directo a tablas crudas.


-- ============================================================
-- 5. PERMISOS DE INTEGRACION DUCKDB
-- ============================================================

-- El permiso USAGE sobre public y el permiso SELECT
-- sobre public.iceberg_tables se otorgan en la seccion 08,
-- despues de crear las tablas del catalogo JDBC de Iceberg.
--
-- Los permisos sobre la vista materializada se
-- otorgaran despues de su creacion.


-- ============================================================
-- NOTAS
-- ============================================================

-- Los roles NOLOGIN no tienen contrasenas.
-- No pueden conectarse directamente.
--
-- Los usuarios LOGIN se crearan posteriormente.
-- Sus credenciales no se versionaran en Git.
--
-- No otorgamos DELETE, TRUNCATE ni permisos DDL
-- a ninguno de estos roles.
--
-- Los permisos de lectura para las pruebas de ingesta
-- se definiran de forma granular en la seccion 04.

-- SECCION 03 - USUARIO DE INGESTA


-- ============================================================
-- PRE-ENTREGA 06 - POSTGRESQL
-- USUARIO DE APLICACION PARA INGESTA KINESIS
-- ============================================================

-- Crear el usuario solamente si no existe.
-- Inicialmente NOLOGIN hasta configurar su contrasena.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'ingestion_app'
    ) THEN

        CREATE ROLE ingestion_app
            NOLOGIN
            INHERIT;

    END IF;
END
$$;

-- Asociar el usuario con el rol de minimo privilegio.
GRANT ingestion_writer TO ingestion_app;

-- IMPORTANTE:
-- La contrasena se configurara por separado.
-- Nunca almacenar contrasenas en archivos SQL de Git.


-- SECCION 04 - PERMISOS GRANULARES PARA PRUEBAS DE INGESTA

-- ============================================================
-- PRE-ENTREGA 06 - POSTGRESQL
-- PERMISOS MINIMOS PARA PRUEBAS DE INGESTA
-- ============================================================

-- Los scripts verify_failure_recovery.py y
-- verify_idempotent_replay.py reutilizan la conexion
-- de ingestion_app y ejecutan COUNT(sequence_number)
-- filtrando por stream_name y shard_id.
-- Por eso se concede SELECT solo sobre esas tres columnas.
-- La insercion RAW usa ON CONFLICT DO NOTHING sin
-- conflict_target ni RETURNING; no requiere este SELECT.
-- No otorgamos SELECT sobre el JSONB ni sobre
-- los datos de negocio del evento.

GRANT SELECT (
    stream_name,
    shard_id,
    sequence_number
)
ON analytics.kinesis_events
TO ingestion_writer;

-- SECCION 05 - VISTA MATERIALIZADA

-- ============================================================
-- PRE-ENTREGA 06 - DATA ENGINEERING
-- VISTA MATERIALIZADA PARA ANALITICA
-- ============================================================

-- Convertir los eventos JSONB en columnas estructuradas.
-- Los datos originales permanecen en kinesis_events.
-- El consumidor valida el contrato antes de persistir.
-- Los casts directos dependen de datos compatibles; una
-- insercion invalida por otra via podria impedir el refresco.

CREATE MATERIALIZED VIEW IF NOT EXISTS
analytics.mv_transactions AS

SELECT
    stream_name,
    shard_id,
    sequence_number,
    (payload ->> 'transaction_id')::UUID AS transaction_id,

    -- Campos extraidos del JSONB.
    payload ->> 'user_id' AS user_id,
    payload ->> 'event_type' AS event_type,
    (payload ->> 'amount')::NUMERIC AS amount,
    payload ->> 'currency' AS currency,

    -- Tiempos del evento y de la ingesta.
    (payload ->> 'timestamp')::TIMESTAMPTZ AS event_time,
    approximate_arrival_timestamp,
    arrival_timestamp,

    -- Lag de ingesta: Kinesis a PostgreSQL.
    EXTRACT(
        EPOCH FROM (
            arrival_timestamp
            - approximate_arrival_timestamp
        )
    ) AS ingestion_lag_seconds,

    -- Latencia total: evento a PostgreSQL.
    EXTRACT(
        EPOCH FROM (
            arrival_timestamp - event_time
        )
    ) AS end_to_end_latency_seconds

FROM analytics.kinesis_events

WITH DATA;


-- ============================================================
-- INDICE UNICO
-- ============================================================

-- Permite realizar refrescos CONCURRENTLY.
-- Cada transaccion debe ser unica dentro del stream.

CREATE UNIQUE INDEX IF NOT EXISTS
idx_mv_transactions_unique
ON analytics.mv_transactions (
    stream_name,
    transaction_id
);


-- ============================================================
-- PERMISOS ANALITICOS
-- ============================================================

-- Los lectores solo acceden a la vista preparada.
-- No necesitan consultar directamente el JSONB crudo.

GRANT SELECT
ON analytics.mv_transactions
TO analytics_reader, duckdb_reader;

-- SECCION 06 - ROL PROPIETARIO DE LA VISTA MATERIALIZADA

-- ============================================================
-- PRE-ENTREGA 06 - POSTGRESQL
-- ROL PARA REFRESCO DE VISTA MATERIALIZADA
-- ============================================================

-- Crear un rol propietario sin acceso directo.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'mv_refresh_owner'
    ) THEN
        CREATE ROLE mv_refresh_owner NOLOGIN;
    END IF;
END
$$;

-- Permitir acceso al esquema.
GRANT USAGE ON SCHEMA analytics
TO mv_refresh_owner;

-- El propietario necesita consultar la fuente
-- para reconstruir el contenido de la vista.
GRANT SELECT ON analytics.kinesis_events
TO mv_refresh_owner;

-- Permiso temporal para transferir la propiedad.
GRANT CREATE ON SCHEMA analytics
TO mv_refresh_owner;

-- Asignar la propiedad de la vista al nuevo rol.
ALTER MATERIALIZED VIEW analytics.mv_transactions
OWNER TO mv_refresh_owner;

-- Retirar el permiso de creacion de objetos.
REVOKE CREATE ON SCHEMA analytics
FROM mv_refresh_owner;

-- SECCION 07 - USUARIO DE REFRESCO PERIODICO


-- ============================================================
-- PRE-ENTREGA 06 - POSTGRESQL
-- USUARIO DE SERVICIO PARA REFRESCO PERIODICO
-- ============================================================

-- Crear cuenta inicialmente sin LOGIN.
-- La contrasena se configurara por separado.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'mv_refresh_app'
    ) THEN
        CREATE ROLE mv_refresh_app
            NOLOGIN
            INHERIT;
    END IF;
END
$$;

-- Heredar los permisos del propietario de la vista.
-- Sin permiso para delegar el rol ni cambiar a el
-- explicitamente mediante SET ROLE.

GRANT mv_refresh_owner TO mv_refresh_app
    WITH INHERIT TRUE, SET FALSE;

-- No almacenar contrasenas en este archivo.
-- No otorgar SUPERUSER ni CREATEDB.


-- SECCION 08 - CATALOGO JDBC ICEBERG Y ACCESO DUCKDB


-- ============================================================
-- PRE-ENTREGA 06 - DATA ENGINEERING
-- CATALOGO JDBC ICEBERG Y ACCESO DUCKDB
-- ============================================================

-- ============================================================
-- 1. USUARIOS DE SERVICIO
-- ============================================================

-- Crear usuarios sin credenciales almacenadas en Git.
-- El LOGIN se habilitara al configurar sus contrasenas.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'lakehouse_user'
    ) THEN
        CREATE ROLE lakehouse_user NOLOGIN INHERIT;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'duckdb_app'
    ) THEN
        CREATE ROLE duckdb_app NOLOGIN INHERIT;
    END IF;
END
$$;


-- ============================================================
-- 2. TABLAS DEL CATALOGO JDBC
-- ============================================================

-- Estructuras recuperadas del catalogo JDBC funcional
-- de Apache Iceberg 1.10.1 sobre PostgreSQL 16.

CREATE TABLE IF NOT EXISTS public.iceberg_namespace_properties (
    catalog_name VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    property_key VARCHAR(255) NOT NULL,
    property_value VARCHAR(1000),

    CONSTRAINT iceberg_namespace_properties_pkey
        PRIMARY KEY (
            catalog_name,
            namespace,
            property_key
        )
);

CREATE TABLE IF NOT EXISTS public.iceberg_tables (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    metadata_location VARCHAR(1000),
    previous_metadata_location VARCHAR(1000),

    CONSTRAINT iceberg_tables_pkey
        PRIMARY KEY (
            catalog_name,
            table_namespace,
            table_name
        )
);


-- ============================================================
-- 3. PERMISOS DEL CATALOGO FLINK
-- ============================================================

-- Base fija del laboratorio de la Pre-entrega 06.
-- Proyecto Final: parametrizar el nombre de la base y
-- revisar las validaciones de los scripts que lo fijan.
GRANT CONNECT ON DATABASE lakehouse
TO lakehouse_user;

GRANT USAGE ON SCHEMA public
TO lakehouse_user;

-- Flink necesita administrar los registros del catalogo,
-- pero no crear nuevas estructuras en el esquema public.

GRANT SELECT, INSERT, UPDATE, DELETE
ON public.iceberg_namespace_properties,
   public.iceberg_tables
TO lakehouse_user;


-- ============================================================
-- 4. PERMISOS DE INTEGRACION DUCKDB
-- ============================================================

GRANT duckdb_reader TO duckdb_app;

GRANT USAGE ON SCHEMA public
TO duckdb_reader;

-- DuckDB solo necesita consultar la ubicacion vigente
-- de los metadatos de las tablas Iceberg.

GRANT SELECT ON public.iceberg_tables
TO duckdb_reader;


-- ============================================================
-- 5. SEGURIDAD
-- ============================================================

-- No almacenar contrasenas en este archivo.
-- No otorgar SUPERUSER ni CREATEDB.
-- No otorgar CREATE sobre el esquema public.
-- La configuracion de credenciales se realiza por separado.

COMMIT;

-- ============================================================
-- APENDICE 09 - SQL DE INTEGRACION EN DUCKDB
-- ============================================================
-- DOCUMENTACION: NO EJECUTAR EN POSTGRESQL.
-- Este apendice esta completamente comentado para preservar
-- la inicializacion automatica de PostgreSQL mediante Docker.
-- Fuente: legacy/app/query_integrated.py (motor DuckDB; historico
-- de la Pre-entrega 06, con puerto 5433 y endpoint 4566 fijos).
-- Vigente en el Capstone: app/reconcile_batch.py, parametrizado.
-- El script carga postgres, httpfs e iceberg, fija UTC y
-- realiza ATTACH AS pg (TYPE postgres, READ_ONLY) con las
-- credenciales de duckdb_app tomadas de .env.
-- Las consultas siguientes se ejecutan en la misma sesion.
--
-- 1. EXTENSIONES Y CONEXION POSTGRESQL DE SOLO LECTURA
-- INSTALL postgres;
-- LOAD postgres;
-- INSTALL httpfs;
-- LOAD httpfs;
-- INSTALL iceberg;
-- LOAD iceberg;
-- SET TimeZone = 'UTC';
-- Ejemplo documental: *** no es una contrasena real.
-- El script construye la cadena con make_conninfo y .env.
-- ATTACH 'host=127.0.0.1 port=5433 dbname=lakehouse user=duckdb_app password=*** connect_timeout=5'
--     AS pg (TYPE postgres, READ_ONLY);
--
-- 2. CONFIGURACION S3 LOCALSTACK (credenciales ficticias)
-- CREATE SECRET localstack_secret (
--     TYPE S3,
--     KEY_ID 'test',
--     SECRET 'test',
--     REGION 'us-east-1',
--     ENDPOINT 'localhost:4566',
--     URL_STYLE 'path',
--     USE_SSL false,
--     SCOPE 's3://lakehouse/'
-- )
--
-- 3. METADATA VIGENTE DESDE EL CATALOGO JDBC
-- SELECT metadata_location
-- FROM postgres_query(
--     'pg',
--     'SELECT metadata_location
--      FROM public.iceberg_tables
--      WHERE catalog_name = ''jdbc_catalog''
--        AND table_namespace = ''lakehouse_db''
--        AND table_name = ''transaction_metrics'''
-- )
--
-- 4. FULL OUTER JOIN ENTRE RAMA CALIENTE E HISTORICA
-- Parametros vinculados por Python, en orden:
-- window_start, window_end, metadata_location.
-- Las fechas se normalizan a UTC; ventana de 60 segundos.
-- WITH params AS (
--
--     SELECT
--         CAST(? AS TIMESTAMP) AS start_time,
--         CAST(? AS TIMESTAMP) AS end_time
--
-- ),
--
-- hot_events AS (
--
--     SELECT *
--     FROM postgres_query(
--         'pg',
--         'SELECT
--             event_type,
--             amount,
--             event_time AT TIME ZONE ''UTC'' AS event_time_utc
--          FROM analytics.mv_transactions'
--     )
--
-- ),
--
-- hot_metrics AS (
--
--     SELECT
--         DATE_TRUNC('minute', event_time_utc) AS window_start,
--
--         DATE_TRUNC('minute', event_time_utc)
--             + INTERVAL '60 seconds' AS window_end,
--
--         event_type,
--         COUNT(*) AS transaction_count,
--         SUM(amount) AS total_amount,
--         AVG(amount) AS average_amount
--
--     FROM hot_events
--     CROSS JOIN params
--
--     WHERE event_time_utc >= start_time
--       AND event_time_utc < end_time
--
--     GROUP BY 1, 2, 3
--
-- ),
--
-- historical_metrics AS (
--
--     SELECT
--         window_start,
--         window_end,
--         event_type,
--         transaction_count,
--         total_amount,
--         average_amount
--
--     FROM iceberg_scan(?)
--     CROSS JOIN params
--
--     WHERE window_start = start_time
--       AND window_end = end_time
--
-- )
--
-- SELECT
--     COALESCE(h.event_type, c.event_type) AS event_type,
--
--     h.transaction_count AS historical_count,
--     c.transaction_count AS hot_count,
--
--     h.total_amount AS historical_total,
--     c.total_amount AS hot_total,
--
--     h.average_amount AS historical_avg,
--     c.average_amount AS hot_avg,
--
--     CASE
--         WHEN h.event_type IS NULL
--             THEN 'MISSING_HISTORICAL'
--
--         WHEN c.event_type IS NULL
--             THEN 'MISSING_HOT'
--
--         WHEN h.transaction_count = c.transaction_count
--
--          AND ABS(h.total_amount - c.total_amount) < 0.000001
--
--          AND ABS(h.average_amount - c.average_amount) < 0.000001
--
--             THEN 'OK'
--
--         ELSE 'MISMATCH'
--
--     END AS consistency_status
--
-- FROM historical_metrics h
--
-- FULL OUTER JOIN hot_metrics c
--
--     ON h.window_start = c.window_start
--    AND h.window_end = c.window_end
--    AND h.event_type = c.event_type
--
-- ORDER BY event_type
