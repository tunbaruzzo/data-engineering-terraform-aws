package com.dataengineering;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

/**
 * Modos LOCAL y AWS de RuntimeConfig, sin conexiones reales: solo se
 * construye y valida la configuracion.
 */
class RuntimeConfigTest {

    private static final String LOCAL_ARN =
            "arn:aws:kinesis:us-east-1:000000000000:stream/data-engineering-local-stream";
    private static final String AWS_ARN =
            "arn:aws:kinesis:us-east-1:123456789012:stream/data-engineering-dev-stream";

    // ========================================================
    // LOCAL
    // ========================================================

    private static Map<String, String> localEnv() {
        Map<String, String> env = new HashMap<>();
        env.put("AWS_REGION", "us-east-1");
        env.put("FLINK_LOCALSTACK_ENDPOINT", "http://localstack:4566");
        env.put("FLINK_WAREHOUSE_URI", "s3://lakehouse/warehouse");
        env.put("FLINK_CATALOG_NAME", "jdbc_catalog");
        env.put("FLINK_ICEBERG_DATABASE", "lakehouse_db");
        env.put("FLINK_ICEBERG_TABLE", "transaction_metrics");
        env.put("FLINK_CATALOG_JDBC_URL", "jdbc:postgresql://postgres:5432/lakehouse");
        env.put("POSTGRES_USER", "usuario");
        env.put("POSTGRES_PASSWORD", "clave-de-prueba");
        env.put("FLINK_PARALLELISM", "1");
        env.put("FLINK_SINK_PARALLELISM", "1");
        return env;
    }

    @Test
    void localModeKeepsHistoricJdbcConfiguration() {
        RuntimeConfig c = RuntimeConfig.forLocal(localEnv(), new String[] {LOCAL_ARN});

        assertEquals(RuntimeConfig.Mode.LOCAL, c.mode);
        assertEquals(RuntimeConfig.JDBC_CATALOG_IMPL, c.catalogImpl);
        assertEquals(Integer.valueOf(1), c.parallelism);
        assertTrue(c.manageCheckpointing);
        assertFalse(c.requireExistingNamespace);
        assertEquals("Capstone - Local Iceberg Lakehouse", c.jobName);
        assertEquals("Kinesis LocalStack", c.sourceName);
        assertNull(c.tableLocation("late_events"));
        // Mismas propiedades de catalogo que el job previo a 1.4.C.
        assertEquals(Arrays.asList("uri", "jdbc.user", "jdbc.password", "warehouse", "io-impl",
                "s3.endpoint", "s3.path-style-access", "client.region", "s3.access-key-id",
                "s3.secret-access-key"), Arrays.asList(c.catalogProperties().keySet().toArray()));
        assertEquals("http://localstack:4566", c.catalogProperties().get("s3.endpoint"));
        assertEquals("test", c.catalogProperties().get("s3.access-key-id"));
        assertEquals("http://localstack:4566", c.sourceProperties().get("aws.endpoint"));
        assertEquals("ENV_VAR", c.sourceProperties().get("aws.credentials.provider"));
        assertEquals(60, c.settings.windowSeconds);
        assertEquals(60, c.settings.checkpointIntervalSeconds);
    }

    @Test
    void localJobNameIsDeclaredLiterallyInLakehouseJob() throws Exception {
        // Regresion 1.7: el Submit busca el literal en LakehouseJob.java.
        String source = new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(
                "src", "main", "java", "com", "dataengineering", "LakehouseJob.java")),
                java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(source.contains("\"Capstone - Local Iceberg Lakehouse\""));
        assertEquals("Capstone - Local Iceberg Lakehouse", LakehouseJob.LOCAL_JOB_NAME);
        assertEquals(LakehouseJob.LOCAL_JOB_NAME,
                RuntimeConfig.forLocal(localEnv(), new String[] {LOCAL_ARN}).jobName);
    }

    @Test
    void localModeLogSummaryHasNoSecrets() {
        String summary = RuntimeConfig.forLocal(localEnv(), new String[] {LOCAL_ARN}).toString();
        assertFalse(summary.contains("clave-de-prueba"));
        assertFalse(summary.contains("jdbc:postgresql"));
    }

    @Test
    void localModeRequiresStreamArgument() {
        assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfig.forLocal(localEnv(), new String[0]));
        assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfig.forLocal(localEnv(), new String[] {LOCAL_ARN, "extra"}));
    }

    @Test
    void localModeRejectsMissingOrForeignEndpoint() {
        Map<String, String> missing = localEnv();
        missing.remove("FLINK_LOCALSTACK_ENDPOINT");
        assertThrows(IllegalStateException.class,
                () -> RuntimeConfig.forLocal(missing, new String[] {LOCAL_ARN}));

        for (String endpoint : new String[] {"https://kinesis.us-east-1.amazonaws.com",
                "http://127.0.0.1:4571", ""}) {
            Map<String, String> env = localEnv();
            env.put("FLINK_LOCALSTACK_ENDPOINT", endpoint);
            assertThrows(IllegalStateException.class,
                    () -> RuntimeConfig.forLocal(env, new String[] {LOCAL_ARN}));
        }
    }

    @Test
    void localModeRejectsIncompleteEnvironment() {
        for (String name : new String[] {"AWS_REGION", "FLINK_CATALOG_JDBC_URL", "POSTGRES_PASSWORD",
                "FLINK_WAREHOUSE_URI", "FLINK_PARALLELISM"}) {
            Map<String, String> env = localEnv();
            env.remove(name);
            assertThrows(IllegalStateException.class,
                    () -> RuntimeConfig.forLocal(env, new String[] {LOCAL_ARN}), name);
        }
    }

    @Test
    void localModeRejectsGlueCatalog() {
        Map<String, String> env = localEnv();
        env.put("FLINK_CATALOG_TYPE", "glue");
        assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfig.forLocal(env, new String[] {LOCAL_ARN}));
    }

    @Test
    void localModeRejectsQuarantineTableEqualToMetrics() {
        Map<String, String> env = localEnv();
        env.put("FLINK_LATE_TABLE", "transaction_metrics");
        assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfig.forLocal(env, new String[] {LOCAL_ARN}));
    }

    // ========================================================
    // AWS
    // ========================================================

    /** Mismos grupos y claves que terraform/modules/flink/main.tf. */
    private static Map<String, Properties> awsGroups() {
        Properties lake = new Properties();
        lake.setProperty("runtime.mode", "aws");
        lake.setProperty("catalog.type", "glue");
        lake.setProperty("catalog.name", "glue_catalog");
        lake.setProperty("catalog.database", "lakehouse_db");
        lake.setProperty("catalog.metrics_table", "transaction_metrics");
        lake.setProperty("catalog.warehouse", "s3://data-engineering-dev-123456789012/lakehouse/");
        lake.setProperty("aws.region", "us-east-1");
        lake.setProperty("sink.parallelism", "1");

        Properties input = new Properties();
        input.setProperty("stream.arn", AWS_ARN);
        input.setProperty("aws.region", "us-east-1");

        Properties job = new Properties();
        job.setProperty("FLINK_WINDOW_SECONDS", "60");
        job.setProperty("FLINK_WATERMARK_SECONDS", "10");
        job.setProperty("FLINK_IDLENESS_SECONDS", "30");
        job.setProperty("FLINK_ALLOWED_LATENESS_SECONDS", "0");
        job.setProperty("FLINK_DEDUP_TTL_HOURS", "24");
        job.setProperty("FLINK_LATE_TABLE", "late_events");
        job.setProperty("FLINK_INVALID_TABLE", "invalid_events");

        Map<String, Properties> groups = new HashMap<>();
        groups.put(RuntimeConfig.GROUP_LAKEHOUSE, lake);
        groups.put(RuntimeConfig.GROUP_INPUT, input);
        groups.put(RuntimeConfig.GROUP_JOB, job);
        return groups;
    }

    private static Map<String, String> awsEnv() {
        // Managed Flink no expone las variables del laboratorio local.
        return new HashMap<>();
    }

    @Test
    void awsModeUsesGlueS3AndServiceManagedRuntime() {
        RuntimeConfig c = RuntimeConfig.forAws(awsGroups(), awsEnv());

        assertEquals(RuntimeConfig.Mode.AWS, c.mode);
        assertEquals(RuntimeConfig.GLUE_CATALOG_IMPL, c.catalogImpl);
        assertEquals(AWS_ARN, c.streamArn);
        assertNull(c.parallelism);
        assertFalse(c.manageCheckpointing);
        assertTrue(c.requireExistingNamespace);
        assertEquals(1, c.sinkParallelism);
        assertEquals("transaction_metrics", c.metricsTable);
        assertEquals("s3://data-engineering-dev-123456789012/lakehouse/late_events/",
                c.tableLocation("late_events"));
        assertEquals(RuntimeConfig.S3_FILE_IO, c.catalogProperties().get("io-impl"));
        assertEquals("us-east-1", c.catalogProperties().get("client.region"));
        assertEquals("AUTO", c.sourceProperties().get("aws.credentials.provider"));
        // Sin endpoints, credenciales estaticas ni JDBC.
        for (Map<String, String> props : Arrays.asList(c.catalogProperties(), c.sourceProperties())) {
            for (String key : props.keySet()) {
                assertFalse(key.contains("endpoint") || key.contains("access-key")
                        || key.contains("secret") || key.startsWith("jdbc") || key.equals("uri"), key);
            }
        }
        // Mismos parametros temporales que el laboratorio.
        assertEquals(60, c.settings.windowSeconds);
        assertEquals(10, c.settings.watermarkSeconds);
        assertEquals(30, c.settings.idlenessSeconds);
        assertEquals(24, c.settings.dedupTtlHours);
    }

    @Test
    void awsModeNormalizesWarehouseAndAppliesDefaults() {
        Map<String, Properties> groups = awsGroups();
        groups.get(RuntimeConfig.GROUP_LAKEHOUSE).setProperty("catalog.warehouse", "s3://bucket-x/lakehouse");
        groups.get(RuntimeConfig.GROUP_LAKEHOUSE).remove("catalog.name");
        groups.get(RuntimeConfig.GROUP_LAKEHOUSE).remove("sink.parallelism");
        groups.remove(RuntimeConfig.GROUP_JOB);
        RuntimeConfig c = RuntimeConfig.forAws(groups, awsEnv());
        assertEquals("s3://bucket-x/lakehouse/", c.warehouse);
        assertEquals("glue_catalog", c.catalogName);
        assertEquals(1, c.sinkParallelism);
        assertEquals("late_events", c.settings.lateTable);
    }

    @Test
    void awsModeRequiresExplicitOptIn() {
        assertThrows(IllegalStateException.class, () -> RuntimeConfig.forAws(new HashMap<>(), awsEnv()));
        assertThrows(IllegalStateException.class, () -> RuntimeConfig.forAws(null, awsEnv()));

        Map<String, Properties> noMode = awsGroups();
        noMode.get(RuntimeConfig.GROUP_LAKEHOUSE).remove("runtime.mode");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(noMode, awsEnv()));

        Map<String, Properties> noInput = awsGroups();
        noInput.remove(RuntimeConfig.GROUP_INPUT);
        assertThrows(IllegalStateException.class, () -> RuntimeConfig.forAws(noInput, awsEnv()));
    }

    @Test
    void awsModeRejectsJdbcCatalog() {
        Map<String, Properties> groups = awsGroups();
        groups.get(RuntimeConfig.GROUP_LAKEHOUSE).setProperty("catalog.type", "jdbc");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(groups, awsEnv()));
    }

    @Test
    void awsModeRejectsLocalLaboratorySignals() {
        Map<String, String> env = awsEnv();
        env.put("FLINK_LOCALSTACK_ENDPOINT", "http://localstack:4566");
        assertThrows(IllegalStateException.class, () -> RuntimeConfig.forAws(awsGroups(), env));

        String[][] cases = {
            {RuntimeConfig.GROUP_LAKEHOUSE, "s3.endpoint", "https://s3.amazonaws.com"},
            {RuntimeConfig.GROUP_INPUT, "aws.endpoint", "http://localstack:4566"},
            {RuntimeConfig.GROUP_LAKEHOUSE, "s3.access-key-id", "test"},
            {RuntimeConfig.GROUP_LAKEHOUSE, "jdbc.password", "x"},
            {RuntimeConfig.GROUP_LAKEHOUSE, "catalog.warehouse", "s3://localstack-bucket/lakehouse/"},
        };
        for (String[] c : cases) {
            Map<String, Properties> groups = awsGroups();
            groups.get(c[0]).setProperty(c[1], c[2]);
            assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(groups, awsEnv()),
                    c[1]);
        }
    }

    @Test
    void awsModeRejectsInconsistentStreamAndRegion() {
        Map<String, Properties> localAccount = awsGroups();
        localAccount.get(RuntimeConfig.GROUP_INPUT).setProperty("stream.arn", LOCAL_ARN);
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(localAccount, awsEnv()));

        Map<String, Properties> otherRegion = awsGroups();
        otherRegion.get(RuntimeConfig.GROUP_INPUT).setProperty("stream.arn",
                "arn:aws:kinesis:sa-east-1:123456789012:stream/data-engineering-dev-stream");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(otherRegion, awsEnv()));

        Map<String, Properties> regionMismatch = awsGroups();
        regionMismatch.get(RuntimeConfig.GROUP_INPUT).setProperty("aws.region", "us-west-2");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(regionMismatch, awsEnv()));

        Map<String, Properties> badWarehouse = awsGroups();
        badWarehouse.get(RuntimeConfig.GROUP_LAKEHOUSE).setProperty("catalog.warehouse", "s3a://bucket/x");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(badWarehouse, awsEnv()));
    }

    @Test
    void awsModeRejectsServiceManagedOrUnknownJobSettings() {
        Map<String, Properties> checkpoint = awsGroups();
        checkpoint.get(RuntimeConfig.GROUP_JOB).setProperty("FLINK_CHECKPOINT_INTERVAL_SECONDS", "60");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(checkpoint, awsEnv()));

        Map<String, Properties> typo = awsGroups();
        typo.get(RuntimeConfig.GROUP_JOB).setProperty("FLINK_WINDOWS_SECONDS", "60");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(typo, awsEnv()));

        Map<String, Properties> outOfRange = awsGroups();
        outOfRange.get(RuntimeConfig.GROUP_JOB).setProperty("FLINK_WINDOW_SECONDS", "0");
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfig.forAws(outOfRange, awsEnv()));
    }

    @Test
    void awsDependenciesArePackagedWithoutPostgresDriver() throws Exception {
        // Clases necesarias en modo AWS (presentes en el classpath de compilacion).
        for (String name : new String[] {
                RuntimeConfig.GLUE_CATALOG_IMPL,
                RuntimeConfig.S3_FILE_IO,
                "software.amazon.awssdk.services.glue.GlueClient",
                "software.amazon.awssdk.services.s3.S3Client",
                "com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime"}) {
            Class.forName(name, false, getClass().getClassLoader());
        }
        // El catalogo Glue no necesita el driver JDBC (scope provided).
        assertFalse(RuntimeConfig.forAws(awsGroups(), awsEnv()).catalogProperties().containsKey("uri"));
    }
}
