package io.github.pabloterrobav.avrorollout.operator;

import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.client.KubernetesClient;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.apache.kafka.common.KafkaException;
import io.github.pabloterrobav.avrorollout.operator.crd.Ref;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaGovernance;
import io.github.pabloterrobav.avrorollout.rollout.RolloutOrder;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.Settings;
import io.github.pabloterrobav.avrorollout.runtime.coordinator.CoordinatorProcess;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

/**
 * De un {@code SchemaGovernance} a la conexión con su cluster de Kafka, con la identidad del operador
 * ({@code KafkaUser avro-operator}). Los certificados se leen de los {@code Secret} de Strimzi por la API de Kubernetes
 * (no se montan): así un solo operador sirve a varios clusters.
 *
 * <p>Las órdenes de un mismo cluster se dan de una en una ({@link Connection#order}): el coordinador reconstruye el
 * estado, valida y publica, y dos órdenes a la vez podrían validarse contra el mismo estado.
 */
public final class Governances {

    /** El usuario de Kafka del operador: lo crea el propio {@code SchemaGovernance}. */
    public static final String OPERATOR_USER = "avro-operator";
    /** Cuánto vale la foto del estado de los rollouts antes de volver a leerla de Kafka. */
    private static final long SNAPSHOT_MILLIS = 2_000;
    /**
     * Cuánto espera el operador a Kafka en cada llamada (los clientes esperan por defecto 30-60 s). Las llamadas de un
     * cluster van de una en una: con su Kafka caído, cada recurso esperaría en cola este tiempo (docs/diario/08 §7.9).
     */
    static final String KAFKA_TIMEOUT_MS = "10000";
    /** Cuánto se recuerda que el Kafka de un cluster no responde: en ese rato, «sin conexión» sin volver a intentarlo. */
    static final long FAILURE_MILLIS = 10_000;

    private final Path workDir;
    private final Map<String, Connection> connections = new ConcurrentHashMap<>();

    public Governances(Path workDir) {
        this.workDir = workDir;
    }

    /** La conexión aún no es posible (falta el {@code SchemaGovernance}, o el usuario de Kafka aún no está listo). */
    public static final class NotReady extends RuntimeException {
        public NotReady(String message) {
            super(message);
        }
    }

    /** La conexión con el cluster del {@code SchemaGovernance} de {@code ref} (en {@code defaultNamespace} si no dice). */
    public Connection connect(KubernetesClient k8s, Ref ref, String defaultNamespace) {
        String ns = ref.namespaceOr(defaultNamespace);
        SchemaGovernance g = k8s.resources(SchemaGovernance.class).inNamespace(ns).withName(ref.name).get();
        if (g == null) {
            throw new NotReady("no existe el SchemaGovernance " + ns + "/" + ref.name);
        }
        String key = ns + "/" + ref.name;
        Connection c = connections.get(key);
        if (c != null && c.version.equals(g.getMetadata().getResourceVersion())) {
            return c;
        }
        Connection fresh = new Connection(g.getMetadata().getResourceVersion(), build(k8s, g), System::currentTimeMillis);
        connections.put(key, fresh);
        return fresh;
    }

    /**
     * Una llamada a Kafka: si el cluster no responde (no se resuelve, no se conecta, se agota el tiempo), es un «aún no»
     * ({@link NotReady}), no un error. Así el reconciliador guarda el motivo en el {@code status} y vuelve a intentarlo
     * cada pocos segundos; si el error llegara al SDK, este se rendiría tras unos reintentos y el recurso se quedaría
     * sin reconciliar aunque Kafka volviera (docs/diario/08, fase 7, paso 7.1).
     */
    static <T> T kafka(String cluster, Supplier<T> call) {
        try {
            return call.get();
        } catch (RuntimeException e) {
            for (Throwable c = e; c != null; c = c.getCause()) {
                if (c instanceof KafkaException) {
                    throw new NotReady("sin conexión con el Kafka de " + cluster + ": " + c.getMessage());
                }
            }
            throw e;
        }
    }

    private ProcessConfig build(KubernetesClient k8s, SchemaGovernance g) {
        String ns = g.getMetadata().getNamespace();
        var spec = g.getSpec();
        Secret user = k8s.secrets().inNamespace(ns).withName(OPERATOR_USER).get();
        Secret ca = k8s.secrets().inNamespace(ns).withName(spec.kafkaRef + "-cluster-ca-cert").get();
        if (user == null || ca == null) {
            throw new NotReady("aún no están los certificados de " + OPERATOR_USER + " (KafkaUser) o de la CA de "
                    + spec.kafkaRef);
        }
        Path dir = workDir.resolve(ns).resolve(g.getMetadata().getName());
        Properties kafka = new Properties();
        kafka.put("bootstrap.servers", GovernanceManifests.bootstrap(g));
        kafka.put("security.protocol", "SSL");
        // Solo en el operador: los procesos de la plataforma siguen con los tiempos por defecto
        kafka.put("default.api.timeout.ms", KAFKA_TIMEOUT_MS);
        kafka.put("request.timeout.ms", KAFKA_TIMEOUT_MS);
        kafka.put("max.block.ms", KAFKA_TIMEOUT_MS);
        kafka.put("ssl.truststore.type", "PKCS12");
        kafka.put("ssl.truststore.location", write(dir.resolve("ca.p12"), data(ca, "ca.p12")).toString());
        kafka.put("ssl.truststore.password", text(ca, "ca.password"));
        kafka.put("ssl.keystore.type", "PKCS12");
        kafka.put("ssl.keystore.location", write(dir.resolve("user.p12"), data(user, "user.p12")).toString());
        kafka.put("ssl.keystore.password", text(user, "user.password"));
        Properties settings = new Properties();
        if (spec.settings != null) {
            settings.putAll(spec.settings);
        }
        return new ProcessConfig(spec.cluster, kafka, spec.schemaRegistryUrl, "_schemas",
                spec.cluster + ".platform.schemafacts.v1", new Settings(settings));
    }

    private static byte[] data(Secret s, String key) {
        String v = s.getData() == null ? null : s.getData().get(key);
        if (v == null) {
            throw new NotReady("al Secret " + s.getMetadata().getName() + " le falta " + key);
        }
        return Base64.getDecoder().decode(v);
    }

    private static String text(Secret s, String key) {
        return new String(data(s, key), java.nio.charset.StandardCharsets.UTF_8).trim();
    }

    private static Path write(Path file, byte[] content) {
        try {
            Files.createDirectories(file.getParent());
            Files.write(file, content);
            return file;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Un cluster: su configuración, sus órdenes (de una en una), una foto reciente del estado de sus rollouts y, si su
     * Kafka no responde, el recuerdo de ese fallo durante {@link #FAILURE_MILLIS}.
     */
    public static final class Connection {

        private final String version;
        private final ProcessConfig cfg;
        private final LongSupplier clock;
        private RolloutProjection snapshot;
        private long snapshotAt;
        private NotReady failure;
        private long failedAt;

        Connection(String version, ProcessConfig cfg, LongSupplier clock) {
            this.version = version;
            this.cfg = cfg;
            this.clock = clock;
        }

        public ProcessConfig cfg() {
            return cfg;
        }

        /** El estado de los rollouts: el de hace como mucho dos segundos, o recién leído de Kafka. */
        public synchronized RolloutProjection snapshot() {
            long now = clock.getAsLong();
            if (snapshot == null || now - snapshotAt > SNAPSHOT_MILLIS) {
                snapshot = call(() -> CoordinatorProcess.snapshot(cfg));
                snapshotAt = now;
            }
            return snapshot;
        }

        /**
         * Da una orden al coordinador (reconstruye, valida, publica) y devuelve los eventos aceptados. Lanza
         * {@code RolloutRejectedException} si no vale. Después, la foto se vuelve a leer.
         */
        public synchronized List<RolloutEvent> order(RolloutOrder order, String key) {
            try {
                // Repetir una orden es seguro: sus eventos tienen eventId determinista y no se publican dos veces
                return call(() -> CoordinatorProcess.order(cfg, order, Instant.now(), key));
            } finally {
                snapshot = null;
            }
        }

        /** Los consumer groups enlazados a cada subject, del lineage publicado. */
        public synchronized Map<String, Set<String>> groupsBySubject() {
            return call(() -> LineageProcess.groupsBySubject(cfg));
        }

        /**
         * Una llamada a este Kafka ({@link Governances#kafka}). Si ha fallado hace menos de {@link #FAILURE_MILLIS},
         * ni se intenta: los demás recursos del cluster, que esperan en cola, saben al momento que no hay conexión.
         */
        synchronized <T> T call(Supplier<T> kafkaCall) {
            if (failure != null && clock.getAsLong() - failedAt < FAILURE_MILLIS) {
                throw new NotReady(failure.getMessage());
            }
            try {
                T result = kafka(cfg.cluster(), kafkaCall);
                failure = null;
                return result;
            } catch (NotReady e) {
                failure = e;
                failedAt = clock.getAsLong();
                throw e;
            }
        }
    }
}
