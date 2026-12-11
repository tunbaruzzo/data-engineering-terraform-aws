-- ============================================================
-- DATA ENGINEERING - CAPSTONE REALTIME
-- MIGRACION 002 - FRESCURA DE LA VISTA PARA LA CONCILIACION DUCKDB
-- ============================================================
-- Base de datos: lakehouse. Ejecutar como administrador.
--
-- Incremental, idempotente y no destructiva: un unico GRANT de lectura.
--
-- Motivo: app/reconcile_batch.py lee la rama PostgreSQL desde
-- analytics.mv_transactions, que refleja el ultimo refresco. Para informar
-- la frescura (ultimo refresco OK, filas y max(arrival_timestamp) visible)
-- el rol de lectura DuckDB necesita consultar la bitacora de refrescos.
--
-- Alcance: SELECT sobre analytics.mv_refresh_log para duckdb_reader
-- (lo hereda duckdb_app). Sin INSERT, UPDATE, DELETE ni TRUNCATE: la
-- bitacora la escribe solo mv_refresh_owner. Sin acceso a las tablas
-- crudas (kinesis_events, kinesis_rejected_events, kinesis_checkpoints).
--
-- Dos vias de aplicacion:
-- 1. Instalaciones nuevas: Compose la monta como
--    /docker-entrypoint-initdb.d/03_duckdb_refresh_freshness.sql
--    (despues de 02_capstone_pipeline.sql, que crea la bitacora).
-- 2. Bases existentes (por ejemplo gen4): aplicar solo este archivo con psql
--    del contenedor, tras verificar el proyecto Compose. No re-ejecutar el init.
-- ============================================================

BEGIN;

DO $$
BEGIN
    IF to_regclass('analytics.mv_refresh_log') IS NULL THEN
        RAISE EXCEPTION 'Falta analytics.mv_refresh_log: aplicar primero la migracion 001';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'duckdb_reader') THEN
        RAISE EXCEPTION 'Falta el rol duckdb_reader: aplicar primero preentrega06.sql';
    END IF;
END
$$;

-- Lectura de la bitacora de refrescos para la conciliacion (frescura).
GRANT SELECT ON analytics.mv_refresh_log TO duckdb_reader;

COMMIT;
