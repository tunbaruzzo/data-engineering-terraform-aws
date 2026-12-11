-- ============================================================
-- TABLA APACHE ICEBERG - TRANSACTION METRICS
-- PROYECTO FINAL - DATA ENGINEERING
-- ============================================================

-- Motor SQL: Apache Spark SQL con Apache Iceberg.
--
-- Requiere un catalogo Iceberg previamente configurado
-- y seleccionado, junto con el namespace correspondiente.
--
-- Este DDL representa el esquema utilizado por:
--
-- Local:
-- flink-app/src/main/java/com/dataengineering/LakehouseJob.java
--
-- AWS:
-- terraform/modules/lakehouse/iceberg.tf
--
-- En el despliegue local del Capstone, la creacion de la
-- tabla se realiza automaticamente mediante la API Java
-- de Apache Iceberg.
--
-- Este script constituye una alternativa SQL de creacion.
-- No debe ejecutarse mediante PostgreSQL ni Flink SQL.
-- No requiere incorporar Spark al pipeline de streaming.

CREATE TABLE IF NOT EXISTS transaction_metrics (

    window_start TIMESTAMP_NTZ NOT NULL,

    window_end TIMESTAMP_NTZ NOT NULL,

    event_type STRING NOT NULL,

    transaction_count BIGINT NOT NULL,

    total_amount DOUBLE,

    average_amount DOUBLE

)
USING iceberg

PARTITIONED BY (
    day(window_start)
)

TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet'
);