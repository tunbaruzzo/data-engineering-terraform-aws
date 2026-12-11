package com.dataengineering;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

/**
 * Coherencia declarativa: los grupos de propiedades de
 * terraform/modules/flink/main.tf deben construir una configuracion AWS
 * valida. Solo lee el archivo .tf; no ejecuta Terraform ni se conecta.
 */
class TerraformPropertiesTest {

    private static final Path MODULE = Paths.get("..", "terraform", "modules", "flink", "main.tf");

    private static final Pattern GROUP = Pattern.compile(
            "property_group_id\\s*=\\s*\"([^\"]+)\"\\s*property_map\\s*=\\s*\\{(.*?)\\n\\s*\\}",
            Pattern.DOTALL);
    private static final Pattern ENTRY = Pattern.compile("^\\s*\"([^\"]+)\"\\s*=\\s*(.+?)\\s*$",
            Pattern.MULTILINE);

    /** Valores de ejemplo para las interpolaciones del modulo. */
    private static String resolve(String expression) {
        String v = expression.trim();
        if (v.equals("var.aws_region")) {
            return "us-east-1";
        }
        if (v.equals("var.kinesis_stream_arn")) {
            return "arn:aws:kinesis:us-east-1:123456789012:stream/data-engineering-dev-stream";
        }
        if (v.startsWith("\"") && v.endsWith("\"")) {
            return v.substring(1, v.length() - 1)
                    .replace("${var.data_bucket_name}", "data-engineering-dev-123456789012");
        }
        throw new IllegalStateException("Expresion no prevista en el modulo: " + v);
    }

    private static Map<String, Properties> declaredGroups(String tf) {
        Map<String, Properties> groups = new HashMap<>();
        Matcher g = GROUP.matcher(tf);
        while (g.find()) {
            Properties props = new Properties();
            Matcher e = ENTRY.matcher(g.group(2));
            while (e.find()) {
                props.setProperty(e.group(1), resolve(e.group(2)));
            }
            groups.put(g.group(1), props);
        }
        return groups;
    }

    @Test
    void terraformDeclaresTheJavaJobConfiguration() throws Exception {
        String tf = new String(Files.readAllBytes(MODULE), StandardCharsets.UTF_8)
                .replaceAll("(?m)^\\s*#.*$", "");

        // Sin opciones especificas de PyFlink en el modulo activo.
        assertFalse(tf.contains("kinesis.analytics.flink.run.options"));
        assertFalse(tf.contains("main.py"));
        assertTrue(tf.contains("runtime_environment = \"FLINK-1_20\""));

        Map<String, Properties> groups = declaredGroups(tf);
        assertEquals(3, groups.size(), groups.keySet().toString());

        RuntimeConfig config = RuntimeConfig.forAws(groups, new HashMap<>());
        assertEquals(RuntimeConfig.Mode.AWS, config.mode);
        assertEquals(RuntimeConfig.GLUE_CATALOG_IMPL, config.catalogImpl);
        assertEquals("lakehouse_db", config.database);
        assertEquals("transaction_metrics", config.metricsTable);
        assertEquals("s3://data-engineering-dev-123456789012/lakehouse/", config.warehouse);

        // Mismos parametros temporales que los valores por defecto locales.
        JobSettings local = JobSettings.from(new HashMap<>());
        assertEquals(local.windowSeconds, config.settings.windowSeconds);
        assertEquals(local.watermarkSeconds, config.settings.watermarkSeconds);
        assertEquals(local.idlenessSeconds, config.settings.idlenessSeconds);
        assertEquals(local.allowedLatenessSeconds, config.settings.allowedLatenessSeconds);
        assertEquals(local.dedupTtlHours, config.settings.dedupTtlHours);
        assertEquals(local.lateTable, config.settings.lateTable);
        assertEquals(local.invalidTable, config.settings.invalidTable);
    }
}
