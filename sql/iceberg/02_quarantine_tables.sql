-- ============================================================
-- TABLAS APACHE ICEBERG DE CUARENTENA - LATE / INVALID EVENTS
-- PROYECTO FINAL - DATA ENGINEERING
-- ============================================================

-- Motor SQL: Apache Spark SQL con Apache Iceberg.
--
-- Mismas condiciones que 01_transaction_metrics.sql: requiere
-- un catalogo Iceberg configurado y el namespace seleccionado.
-- No debe ejecutarse mediante PostgreSQL ni Flink SQL.
--
-- Este DDL representa el esquema comun definido en:
--
-- flink-app/src/main/java/com/dataengineering/Quarantine.java
--
-- A diferencia de transaction_metrics (tabla principal, que en
-- AWS declara Terraform en terraform/modules/lakehouse/iceberg.tf),
-- las tablas de cuarentena las crea el propio job de Flink al
-- arrancar, en ambos entornos, si no existen. No se declaran en
-- Terraform ni en Glue por adelantado.
--
--   late_events:    eventos validos que llegan despues de que el
--                   watermark cerro su ventana (kind = 'LATE').
--   invalid_events: eventos que no cumplen el contrato comun
--                   (kind = 'INVALID'; raw_payload conserva el
--                   texto recibido, incluso JSON truncado).
--
-- Los timestamps se guardan sin zona y representan UTC.
-- Los nombres pueden cambiarse con FLINK_LATE_TABLE y
-- FLINK_INVALID_TABLE (JobSettings.java); este script usa los
-- nombres por defecto.
--
-- tests/test_iceberg_ddl.py comprueba que este archivo y
-- 01_transaction_metrics.sql coincidan con los esquemas Java.

CREATE TABLE IF NOT EXISTS late_events (

    kind STRING NOT NULL,

    reason STRING NOT NULL,

    transaction_id STRING,

    event_time TIMESTAMP_NTZ,

    processed_at TIMESTAMP_NTZ NOT NULL,

    raw_payload STRING NOT NULL,

    event_type STRING,

    amount DOUBLE

)
USING iceberg

PARTITIONED BY (
    day(processed_at)
)

TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet'
);

CREATE TABLE IF NOT EXISTS invalid_events (

    kind STRING NOT NULL,

    reason STRING NOT NULL,

    transaction_id STRING,

    event_time TIMESTAMP_NTZ,

    processed_at TIMESTAMP_NTZ NOT NULL,

    raw_payload STRING NOT NULL,

    event_type STRING,

    amount DOUBLE

)
USING iceberg

PARTITIONED BY (
    day(processed_at)
)

TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet'
);
