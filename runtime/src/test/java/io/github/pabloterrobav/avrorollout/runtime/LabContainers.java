package io.github.pabloterrobav.avrorollout.runtime;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.pabloterrobav.avrorollout.runtime.setup.SetupProcess;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Entorno real de los tests de integración: un broker Kafka (KRaft, con autorizador para que {@code describeAcls}
 * funcione como en Strimzi) y un Schema Registry, en Docker. Se arranca <b>una vez</b> por ejecución y lo comparten
 * todos los {@code *IT} (patrón "singleton container"); Testcontainers lo destruye al terminar la JVM.
 *
 * <p>Aislamiento: cada test usa su propio nombre de cluster ({@link #cluster}), así que sus topics de plataforma
 * ({@code <cluster>.platform.*.v1}) y sus tenant topics son suyos. El {@code _schemas} sí es compartido: los tests
 * filtran por sus propios subjects.
 *
 * <p>Sin mTLS: plaintext. Los clientes son los de producción ({@link Clients}); solo cambia la conexión.
 */
@SuppressWarnings("resource") // los contenedores viven lo que la JVM: los cierra Testcontainers (Ryuk)
final class LabContainers {

    /**
     * SR igual que el laboratorio (7.9.11). El broker es 4.0.0: la imagen 3.9.0 rechaza el {@code advertised.listeners}
     * provisional con que la arranca Testcontainers; los clientes (3.9.0) hablan con un broker 4.0 sin cambios.
     */
    static final String KAFKA_IMAGE = image("KAFKA_IMAGE", "apache/kafka:4.0.0");
    static final String SR_IMAGE = image("SR_IMAGE", "confluentinc/cp-schema-registry:7.9.11");

    private static final Network NETWORK = Network.newNetwork();
    private static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
            .withNetwork(NETWORK)
            .withListener("kafka:19092")
            .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
            .withEnv("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true")
            .withEnv("KAFKA_SUPER_USERS", "User:ANONYMOUS");
    private static final GenericContainer<?> SR = new GenericContainer<>(DockerImageName.parse(SR_IMAGE))
            .withNetwork(NETWORK)
            .withExposedPorts(8081)
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
            .dependsOn(KAFKA)
            .waitingFor(Wait.forHttp("/subjects").forStatusCode(200).withStartupTimeout(Duration.ofMinutes(2)));

    /** Los contratos de la plataforma (los tests se ejecutan desde {@code runtime/}). */
    static final Path CONTRACTS = Path.of("..", "contract", "avro");

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String CT = "application/vnd.schemaregistry.v1+json";

    static {
        KAFKA.start();
        SR.start();
    }

    private LabContainers() {
    }

    /** Las imágenes son las del modo Docker Compose ({@code .env} en la raíz), para que no se separen. */
    private static String image(String key, String fallback) {
        try {
            Properties env = new Properties();
            env.load(Files.newBufferedReader(Path.of("..", ".env")));
            return env.getProperty(key, fallback);
        } catch (IOException e) {
            return fallback;
        }
    }

    static String bootstrap() {
        return KAFKA.getBootstrapServers();
    }

    static String schemaRegistryUrl() {
        return "http://" + SR.getHost() + ":" + SR.getMappedPort(8081);
    }

    /**
     * Un cluster lógico nuevo, preparado con {@link SetupProcess} (sus seis topics de plataforma y sus contratos
     * FORWARD_TRANSITIVE, como en Compose). Devuelve la configuración con la que arrancan todos los procesos.
     */
    static ProcessConfig cluster(String name) {
        // Los tests comparten Kafka y SR: dos clases con el mismo cluster lógico comparten sus topics de plataforma
        // (el checkpoint del Watcher, lo ya publicado) y se pisan solo cuando se ejecutan juntas (docs/diario/08 §9.10)
        if (!CLUSTERS.add(name)) {
            throw new IllegalStateException("el cluster lógico '" + name + "' ya lo usa otro test: elige otro nombre");
        }
        Properties kafka = new Properties();
        kafka.put("bootstrap.servers", bootstrap());
        ProcessConfig cfg = new ProcessConfig(name, kafka, schemaRegistryUrl(), "_schemas", platformTopic(name, "schemafacts"));
        SetupProcess.run(cfg, CONTRACTS);
        return cfg;
    }

    private static final java.util.Set<String> CLUSTERS = java.util.concurrent.ConcurrentHashMap.newKeySet();

    static String platformTopic(String cluster, String family) {
        return cluster + ".platform." + family + ".v1";
    }

    static Admin admin() {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap());
        return Admin.create(p);
    }

    static void createTopic(String topic, int partitions) {
        try (Admin admin = admin()) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        } catch (Exception e) {
            throw new IllegalStateException("no se pudo crear " + topic, e);
        }
    }

    // ---- Schema Registry (REST, como el pipeline o un productor) --------------------------------------

    static void setCompatibility(String subject, String compatibility) {
        send("PUT", "/config/" + subject, Map.of("compatibility", compatibility));
    }

    /** Registra una versión y devuelve su schema id. */
    static int register(String subject, String schema) {
        String body = send("POST", "/subjects/" + subject + "/versions", Map.of("schema", schema));
        try {
            return JSON.readTree(body).get("id").asInt();
        } catch (IOException e) {
            throw new IllegalStateException(body, e);
        }
    }

    private static String send(String method, String path, Map<String, String> payload) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(schemaRegistryUrl() + path))
                    .header("Content-Type", CT)
                    .method(method, HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(payload)))
                    .build();
            HttpResponse<String> res = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() / 100 != 2) {
                throw new IllegalStateException(method + " " + path + " -> " + res.statusCode() + " " + res.body());
            }
            return res.body();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // ---- lectura de lo publicado ---------------------------------------------------------------------

    /** Todo lo publicado en un topic (todas las particiones, de principio a fin), con un consumidor de {@link Clients}. */
    static <V> List<V> readAll(ProcessConfig cfg, String topic, Function<ProcessConfig, KafkaConsumer<String, V>> factory) {
        List<V> out = new ArrayList<>();
        try (KafkaConsumer<String, V> consumer = factory.apply(cfg)) {
            List<TopicPartition> tps = consumer.partitionsFor(topic, Duration.ofSeconds(30)).stream()
                    .map(pi -> new TopicPartition(topic, pi.partition())).toList();
            consumer.assign(tps);
            consumer.seekToBeginning(tps);
            var end = consumer.endOffsets(tps);
            while (tps.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, V> r : consumer.poll(Duration.ofSeconds(1))) {
                    if (r.value() != null) {
                        out.add(r.value());
                    }
                }
            }
        }
        return out;
    }
}
