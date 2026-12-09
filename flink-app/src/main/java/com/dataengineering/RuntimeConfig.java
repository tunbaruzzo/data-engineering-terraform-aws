package com.dataengineering;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Configuracion de ejecucion del job en sus dos modos, sin conexiones.
 *
 * LOCAL (laboratorio Docker): un argumento con el ARN del stream, variables de
 * entorno, catalogo JDBC en PostgreSQL, endpoint interno de LocalStack y
 * credenciales ficticias. Es el comportamiento historico del job.
 *
 * AWS (Managed Service for Apache Flink): sin argumentos; propiedades de
 * ejecucion leidas con KinesisAnalyticsRuntime, catalogo AWS Glue, Amazon S3
 * con credenciales del rol de ejecucion (cadena por defecto del SDK) y sin
 * endpoints. Paralelismo y checkpoints los administra el servicio.
 *
 * Ambos modos comparten la logica de negocio, el contrato, la deduplicacion,
 * las ventanas, los UID, las metricas y las cuarentenas: solo cambian el
 * catalogo, el almacenamiento y la fuente de configuracion. Cada modo rechaza
 * las senales del otro para que una configuracion incompleta o mezclada falle
 * antes de conectarse a cualquier servicio.
 */
public final class RuntimeConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum Mode { LOCAL, AWS }

    // Grupos de propiedades declarados en terraform/modules/flink/main.tf.
    public static final String GROUP_LAKEHOUSE = "LakehouseConfig";
    public static final String GROUP_INPUT = "InputStream0";
    public static final String GROUP_JOB = "JobSettings";

    /** Unico endpoint admitido en modo LOCAL (red interna de Docker). */
    public static final String LOCAL_ENDPOINT = "http://localstack:4566";

    public static final String JDBC_CATALOG_IMPL = "org.apache.iceberg.jdbc.JdbcCatalog";
    public static final String GLUE_CATALOG_IMPL = "org.apache.iceberg.aws.glue.GlueCatalog";
    public static final String S3_FILE_IO = "org.apache.iceberg.aws.s3.S3FileIO";

    /** Cuenta por defecto de LocalStack: nunca valida en modo AWS. */
    private static final String LOCALSTACK_ACCOUNT = "000000000000";

    private static final Pattern IDENTIFIER = Pattern.compile("^[A-Za-z0-9_]+$");
    private static final Pattern REGION = Pattern.compile("^[a-z]{2}(-[a-z]+)+-\\d$");
    private static final Pattern STREAM_ARN =
            Pattern.compile("^arn:aws[a-z-]*:kinesis:([a-z0-9-]+):(\\d{12}):stream/[A-Za-z0-9_.-]{1,128}$");
    private static final Pattern S3_WAREHOUSE = Pattern.compile("^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/.+$");

    /** Parametros temporales admitidos en el grupo JobSettings de AWS. */
    static final Set<String> AWS_JOB_KEYS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "FLINK_WINDOW_SECONDS",
            "FLINK_WATERMARK_SECONDS",
            "FLINK_IDLENESS_SECONDS",
            "FLINK_ALLOWED_LATENESS_SECONDS",
            "FLINK_DEDUP_TTL_HOURS",
            "FLINK_LATE_TABLE",
            "FLINK_INVALID_TABLE")));

    /** Variables que delatan el laboratorio local; prohibidas en modo AWS. */
    static final Set<String> LOCAL_ONLY_ENV = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "FLINK_LOCALSTACK_ENDPOINT",
            "FLINK_CATALOG_JDBC_URL")));

    public final Mode mode;
    public final String region;
    public final String streamArn;
    public final String catalogName;
    public final String catalogImpl;
    public final String database;
    public final String metricsTable;
    public final String warehouse;
    /** Null en AWS: el servicio fija el paralelismo (ParallelismConfiguration). */
    public final Integer parallelism;
    public final int sinkParallelism;
    /** False en AWS: el servicio aplica CheckpointConfiguration. */
    public final boolean manageCheckpointing;
    /** True en AWS: la base Glue la crea Terraform; el job no crea namespaces. */
    public final boolean requireExistingNamespace;
    public final String sourceName;
    public final String jobName;
    public final JobSettings settings;

    private final Map<String, String> catalogProperties;
    private final Map<String, String> sourceProperties;

    private RuntimeConfig(Builder b) {
        mode = b.mode;
        region = b.region;
        streamArn = b.streamArn;
        catalogName = b.catalogName;
        catalogImpl = b.catalogImpl;
        database = b.database;
        metricsTable = b.metricsTable;
        warehouse = b.warehouse;
        parallelism = b.parallelism;
        sinkParallelism = b.sinkParallelism;
        manageCheckpointing = b.manageCheckpointing;
        requireExistingNamespace = b.requireExistingNamespace;
        sourceName = b.sourceName;
        jobName = b.jobName;
        settings = b.settings;
        catalogProperties = Collections.unmodifiableMap(new LinkedHashMap<>(b.catalog));
        sourceProperties = Collections.unmodifiableMap(new LinkedHashMap<>(b.source));
        if (settings.lateTable.equals(metricsTable) || settings.invalidTable.equals(metricsTable)) {
            throw new IllegalArgumentException(
                    "Las tablas de cuarentena deben ser distintas de la tabla de metricas");
        }
    }

    public Map<String, String> catalogProperties() {
        return catalogProperties;
    }

    public Map<String, String> sourceProperties() {
        return sourceProperties;
    }

    /**
     * Ubicacion explicita de una tabla nueva. En AWS sigue la convencion de la
     * tabla declarada por Terraform ({@code <warehouse><tabla>/}); en LOCAL es
     * null y se conserva la ubicacion por defecto del catalogo JDBC.
     */
    public String tableLocation(String table) {
        return mode == Mode.AWS ? warehouse + table + "/" : null;
    }

    /** Resumen sin secretos para el log. */
    @Override
    public String toString() {
        return "mode=" + mode + ", region=" + region + ", catalog=" + catalogName + " (" + catalogImpl
                + "), database=" + database + ", table=" + metricsTable + ", warehouse=" + warehouse
                + ", parallelism=" + (parallelism == null ? "servicio" : parallelism)
                + ", sinkParallelism=" + sinkParallelism
                + ", checkpoints=" + (manageCheckpointing ? "codigo" : "servicio")
                + ", " + settings;
    }

    // ========================================================
    // MODO LOCAL
    // ========================================================

    public static RuntimeConfig forLocal(Map<String, String> env, String[] args) {
        if (args == null || args.length != 1 || blank(args[0])) {
            throw new IllegalArgumentException("Se requiere el ARN del stream Kinesis local");
        }
        String catalogType = optional(env, "FLINK_CATALOG_TYPE");
        if (catalogType != null && !"jdbc".equals(catalogType)) {
            throw new IllegalArgumentException("El modo LOCAL solo admite el catalogo jdbc");
        }
        String endpoint = required(env, "FLINK_LOCALSTACK_ENDPOINT");
        if (!LOCAL_ENDPOINT.equals(endpoint)) {
            throw new IllegalStateException("Endpoint LocalStack interno no autorizado");
        }

        Builder b = new Builder(Mode.LOCAL);
        b.region = required(env, "AWS_REGION");
        b.streamArn = args[0].trim();
        b.warehouse = required(env, "FLINK_WAREHOUSE_URI");
        b.catalogName = required(env, "FLINK_CATALOG_NAME");
        b.catalogImpl = JDBC_CATALOG_IMPL;
        b.database = required(env, "FLINK_ICEBERG_DATABASE");
        b.metricsTable = required(env, "FLINK_ICEBERG_TABLE");
        b.parallelism = positive(required(env, "FLINK_PARALLELISM"), "FLINK_PARALLELISM");
        b.sinkParallelism = positive(required(env, "FLINK_SINK_PARALLELISM"), "FLINK_SINK_PARALLELISM");
        b.manageCheckpointing = true;
        b.requireExistingNamespace = false;
        b.sourceName = "Kinesis LocalStack";
        b.jobName = "Capstone - Local Iceberg Lakehouse";
        b.settings = JobSettings.from(env);

        b.catalog.put("uri", required(env, "FLINK_CATALOG_JDBC_URL"));
        b.catalog.put("jdbc.user", required(env, "POSTGRES_USER"));
        b.catalog.put("jdbc.password", required(env, "POSTGRES_PASSWORD"));
        b.catalog.put("warehouse", b.warehouse);
        b.catalog.put("io-impl", S3_FILE_IO);
        b.catalog.put("s3.endpoint", endpoint);
        b.catalog.put("s3.path-style-access", "true");
        b.catalog.put("client.region", b.region);
        // Credenciales ficticias exclusivas de LocalStack.
        b.catalog.put("s3.access-key-id", "test");
        b.catalog.put("s3.secret-access-key", "test");

        b.source.put("aws.region", b.region);
        b.source.put("aws.endpoint", endpoint);
        b.source.put("aws.credentials.provider", "ENV_VAR");
        return new RuntimeConfig(b);
    }

    // ========================================================
    // MODO AWS (MANAGED SERVICE FOR APACHE FLINK)
    // ========================================================

    public static RuntimeConfig forAws(Map<String, Properties> groups, Map<String, String> env) {
        for (String name : LOCAL_ONLY_ENV) {
            if (!blank(env.get(name))) {
                throw new IllegalStateException(
                        "Configuracion ambigua: variable local " + name + " presente en modo AWS");
            }
        }
        if (groups == null || groups.isEmpty()) {
            throw new IllegalStateException(
                    "Sin propiedades de Managed Flink: se requiere el grupo " + GROUP_LAKEHOUSE);
        }
        for (Map.Entry<String, Properties> group : groups.entrySet()) {
            rejectLocalSignals(group.getKey(), group.getValue());
        }
        Properties lake = group(groups, GROUP_LAKEHOUSE);
        Properties input = group(groups, GROUP_INPUT);

        if (!"aws".equals(prop(lake, "runtime.mode"))) {
            throw new IllegalArgumentException(GROUP_LAKEHOUSE + ".runtime.mode debe ser aws");
        }
        if (!"glue".equals(prop(lake, "catalog.type"))) {
            throw new IllegalArgumentException("El modo AWS solo admite el catalogo glue");
        }

        Builder b = new Builder(Mode.AWS);
        b.region = requiredProp(lake, GROUP_LAKEHOUSE, "aws.region");
        if (!REGION.matcher(b.region).matches()) {
            throw new IllegalArgumentException("Region AWS invalida");
        }
        if (!b.region.equals(requiredProp(input, GROUP_INPUT, "aws.region"))) {
            throw new IllegalArgumentException("La region del stream difiere de la del Lakehouse");
        }
        b.streamArn = requiredProp(input, GROUP_INPUT, "stream.arn");
        java.util.regex.Matcher arn = STREAM_ARN.matcher(b.streamArn);
        if (!arn.matches()) {
            throw new IllegalArgumentException("ARN de stream Kinesis invalido");
        }
        if (!arn.group(1).equals(b.region)) {
            throw new IllegalArgumentException("El ARN del stream pertenece a otra region");
        }
        if (LOCALSTACK_ACCOUNT.equals(arn.group(2))) {
            throw new IllegalArgumentException("ARN de LocalStack no admitido en modo AWS");
        }

        String warehouse = requiredProp(lake, GROUP_LAKEHOUSE, "catalog.warehouse");
        if (!S3_WAREHOUSE.matcher(warehouse).matches()) {
            throw new IllegalArgumentException("catalog.warehouse debe ser s3://<bucket>/<prefijo>");
        }
        b.warehouse = warehouse.endsWith("/") ? warehouse : warehouse + "/";
        b.catalogName = identifier(prop(lake, "catalog.name"), "glue_catalog", "catalog.name");
        b.catalogImpl = GLUE_CATALOG_IMPL;
        b.database = identifier(requiredProp(lake, GROUP_LAKEHOUSE, "catalog.database"), null,
                "catalog.database");
        b.metricsTable = identifier(prop(lake, "catalog.metrics_table"), "transaction_metrics",
                "catalog.metrics_table");
        String sink = prop(lake, "sink.parallelism");
        b.sinkParallelism = sink == null ? 1 : positive(sink, "sink.parallelism");
        b.parallelism = null;
        b.manageCheckpointing = false;
        b.requireExistingNamespace = true;
        b.sourceName = "Kinesis Data Streams";
        b.jobName = "Capstone - AWS Iceberg Lakehouse";
        b.settings = JobSettings.from(jobSettings(groups.get(GROUP_JOB)));

        b.catalog.put("warehouse", b.warehouse);
        b.catalog.put("io-impl", S3_FILE_IO);
        b.catalog.put("client.region", b.region);

        b.source.put("aws.region", b.region);
        // Cadena por defecto del SDK: en Managed Flink, el rol de ejecucion.
        b.source.put("aws.credentials.provider", "AUTO");
        return new RuntimeConfig(b);
    }

    private static Map<String, String> jobSettings(Properties props) {
        Map<String, String> values = new HashMap<>();
        if (props == null) {
            return values;
        }
        for (String key : props.stringPropertyNames()) {
            if ("FLINK_CHECKPOINT_INTERVAL_SECONDS".equals(key)) {
                throw new IllegalArgumentException(
                        "En AWS el intervalo de checkpoints lo fija CheckpointConfiguration del servicio");
            }
            if (!AWS_JOB_KEYS.contains(key)) {
                throw new IllegalArgumentException("Propiedad no reconocida en " + GROUP_JOB + ": " + key);
            }
            values.put(key, props.getProperty(key));
        }
        return values;
    }

    /** Rechaza endpoints, credenciales y destinos locales dentro de las propiedades AWS. */
    private static void rejectLocalSignals(String groupName, Properties props) {
        if (props == null) {
            return;
        }
        for (String key : props.stringPropertyNames()) {
            String k = key.toLowerCase(Locale.ROOT);
            if (k.contains("endpoint") || k.contains("access-key") || k.contains("secret")
                    || k.contains("password") || k.contains("jdbc")) {
                throw new IllegalArgumentException(
                        "Propiedad no admitida en modo AWS: " + groupName + "." + key);
            }
            String v = props.getProperty(key, "").toLowerCase(Locale.ROOT);
            if (v.contains("localhost") || v.contains("127.0.0.1") || v.contains("localstack")
                    || v.startsWith("http://") || v.startsWith("jdbc:")) {
                throw new IllegalArgumentException(
                        "Valor local no admitido en modo AWS: " + groupName + "." + key);
            }
        }
    }

    // ========================================================
    // AUXILIARES
    // ========================================================

    private static final class Builder {
        final Mode mode;
        String region;
        String streamArn;
        String catalogName;
        String catalogImpl;
        String database;
        String metricsTable;
        String warehouse;
        Integer parallelism;
        int sinkParallelism;
        boolean manageCheckpointing;
        boolean requireExistingNamespace;
        String sourceName;
        String jobName;
        JobSettings settings;
        final Map<String, String> catalog = new LinkedHashMap<>();
        final Map<String, String> source = new LinkedHashMap<>();

        Builder(Mode mode) {
            this.mode = mode;
        }
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    private static String optional(Map<String, String> env, String name) {
        String value = env.get(name);
        return blank(value) ? null : value.trim();
    }

    private static String required(Map<String, String> env, String name) {
        String value = optional(env, name);
        if (value == null) {
            throw new IllegalStateException("Variable de entorno requerida: " + name);
        }
        return value;
    }

    private static Properties group(Map<String, Properties> groups, String name) {
        Properties props = groups.get(name);
        if (props == null) {
            throw new IllegalStateException("Falta el grupo de propiedades " + name);
        }
        return props;
    }

    private static String prop(Properties props, String key) {
        String value = props.getProperty(key);
        return blank(value) ? null : value.trim();
    }

    private static String requiredProp(Properties props, String groupName, String key) {
        String value = prop(props, key);
        if (value == null) {
            throw new IllegalStateException("Propiedad requerida: " + groupName + "." + key);
        }
        return value;
    }

    private static String identifier(String value, String defaultValue, String name) {
        String v = value == null ? defaultValue : value;
        if (v == null || !IDENTIFIER.matcher(v).matches()) {
            throw new IllegalArgumentException("Identificador invalido en " + name);
        }
        return v;
    }

    private static int positive(String value, String name) {
        int parsed;
        try {
            parsed = Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Valor entero invalido en " + name, e);
        }
        if (parsed < 1) {
            throw new IllegalArgumentException("Valor positivo requerido: " + name);
        }
        return parsed;
    }
}
