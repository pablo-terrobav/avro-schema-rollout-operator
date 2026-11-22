package io.github.pabloterrobav.avrorollout.runtime;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Configuración del Watcher para <em>un</em> cluster (un proceso por cluster en el lab; D-40).
 *
 * <pre>
 * cluster=bss
 * kafka.client.properties=../.lab/certs/bss/avro-watcher/client.properties
 * schema.registry.url=http://localhost:32181
 * schemas.topic=_schemas
 * facts.topic=bss.platform.schemafacts.v1
 * </pre>
 *
 * <p>El mismo fichero puede llevar los ajustes del proceso ({@link Settings}); {@code -D} los sobrescribe.
 */
public record ProcessConfig(
        String cluster,
        Properties kafkaClient,
        String schemaRegistryUrl,
        String schemasTopic,
        String factsTopic,
        Settings settings) {

    /** Sin ajustes propios: solo los {@code -D} (lo usan los tests). */
    public ProcessConfig(String cluster, Properties kafkaClient, String schemaRegistryUrl, String schemasTopic,
                         String factsTopic) {
        this(cluster, kafkaClient, schemaRegistryUrl, schemasTopic, factsTopic, Settings.NONE);
    }

    public static ProcessConfig load(Path file) throws IOException {
        Properties p = read(file);
        Path clientProps = file.toAbsolutePath().getParent().resolve(required(p, "kafka.client.properties"));
        return new ProcessConfig(
                required(p, "cluster"),
                read(clientProps),
                required(p, "schema.registry.url"),
                p.getProperty("schemas.topic", "_schemas"),
                required(p, "facts.topic"),
                new Settings(p));
    }

    /** Topic de evaluaciones del cluster (docs/diario/04 §2: {@code <cluster>.platform.assessments.v1}). */
    public String assessmentsTopic() {
        return cluster + ".platform.assessments.v1";
    }

    /** Topic de eventos de rollout (docs/diario/04 §2: {@code <cluster>.platform.rolloutevents.v1}). */
    public String rolloutEventsTopic() {
        return cluster + ".platform.rolloutevents.v1";
    }

    /** Topic de notificaciones (docs/diario/04 §2: {@code <cluster>.platform.notifications.v1}). */
    public String notificationsTopic() {
        return cluster + ".platform.notifications.v1";
    }

    /** Topic de hechos de lineage (docs/diario/04 §2: {@code <cluster>.platform.lineagefacts.v1}). */
    public String lineageTopic() {
        return cluster + ".platform.lineagefacts.v1";
    }

    /** Topic de hechos de topics (docs/diario/04 §2: {@code <cluster>.platform.topicfacts.v1}). */
    public String topicFactsTopic() {
        return cluster + ".platform.topicfacts.v1";
    }

    /** Copia de las propiedades de conexión (bootstrap + mTLS) para crear un cliente nuevo. */
    public Properties kafka() {
        Properties copy = new Properties();
        copy.putAll(kafkaClient);
        return copy;
    }

    private static Properties read(Path file) throws IOException {
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(file)) {
            p.load(in);
        }
        return p;
    }

    private static String required(Properties p, String key) {
        String v = p.getProperty(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("Falta la propiedad '" + key + "'");
        }
        return v.trim();
    }
}
