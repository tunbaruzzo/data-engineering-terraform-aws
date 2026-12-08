package com.dataengineering;

import java.io.Serializable;
import java.time.Duration;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Parametros temporales y de cuarentena del job.
 *
 * Unica fuente de los valores por defecto acordados. Cada valor puede
 * sobrescribirse con una variable de entorno opcional; una variable vacia
 * equivale a no definirla, de modo que el job funciona sin recrear los
 * contenedores existentes.
 */
public final class JobSettings implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final Pattern IDENTIFIER = Pattern.compile("^[A-Za-z0-9_]+$");

    public final int windowSeconds;
    public final int watermarkSeconds;
    public final int idlenessSeconds;
    public final int allowedLatenessSeconds;
    public final int dedupTtlHours;
    public final int checkpointIntervalSeconds;
    public final String lateTable;
    public final String invalidTable;

    private JobSettings(Map<String, String> env) {
        windowSeconds = intValue(env, "FLINK_WINDOW_SECONDS", 60, 1, 86400);
        watermarkSeconds = intValue(env, "FLINK_WATERMARK_SECONDS", 10, 0, 3600);
        idlenessSeconds = intValue(env, "FLINK_IDLENESS_SECONDS", 30, 1, 3600);
        allowedLatenessSeconds = intValue(env, "FLINK_ALLOWED_LATENESS_SECONDS", 0, 0, 3600);
        dedupTtlHours = intValue(env, "FLINK_DEDUP_TTL_HOURS", 24, 1, 720);
        checkpointIntervalSeconds = intValue(env, "FLINK_CHECKPOINT_INTERVAL_SECONDS", 60, 10, 3600);
        lateTable = identifier(env, "FLINK_LATE_TABLE", "late_events");
        invalidTable = identifier(env, "FLINK_INVALID_TABLE", "invalid_events");
        if (lateTable.equals(invalidTable)) {
            throw new IllegalArgumentException("Las tablas de tardios e invalidos deben ser distintas");
        }
    }

    public static JobSettings fromEnvironment() {
        return from(System.getenv());
    }

    public static JobSettings from(Map<String, String> env) {
        return new JobSettings(env);
    }

    public long windowMs() {
        return windowSeconds * 1000L;
    }

    public long allowedLatenessMs() {
        return allowedLatenessSeconds * 1000L;
    }

    public Duration dedupTtl() {
        return Duration.ofHours(dedupTtlHours);
    }

    @Override
    public String toString() {
        return "window=" + windowSeconds + "s, watermark=" + watermarkSeconds
                + "s, idleness=" + idlenessSeconds + "s, allowedLateness=" + allowedLatenessSeconds
                + "s, dedupTtl=" + dedupTtlHours + "h, checkpoint=" + checkpointIntervalSeconds
                + "s, lateTable=" + lateTable + ", invalidTable=" + invalidTable;
    }

    private static String raw(Map<String, String> env, String name) {
        String value = env.get(name);
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static int intValue(Map<String, String> env, String name, int defaultValue, int min, int max) {
        String value = raw(env, name);
        if (value == null) {
            return defaultValue;
        }
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Valor entero invalido en " + name, e);
        }
        if (parsed < min || parsed > max) {
            throw new IllegalArgumentException(name + " fuera de rango [" + min + ", " + max + "]");
        }
        return parsed;
    }

    private static String identifier(Map<String, String> env, String name, String defaultValue) {
        String value = raw(env, name);
        if (value == null) {
            return defaultValue;
        }
        if (!IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException("Identificador invalido en " + name);
        }
        return value;
    }
}
