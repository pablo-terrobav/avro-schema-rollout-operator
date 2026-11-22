package io.github.pabloterrobav.avrorollout.runtime.setup;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;

/**
 * Prepara un cluster para la plataforma: crea los seis topics de plataforma ({@code <cluster>.platform.<familia>.v1})
 * y registra en el Schema Registry su contrato con {@code FORWARD_TRANSITIVE} (lo que en el lab hacen los
 * {@code KafkaTopic} de {@code infra/} y {@code scripts/register-contract.sh}). Es idempotente: un topic que ya existe
 * se deja como está, y registrar otra vez el mismo contrato devuelve el mismo schema id.
 *
 * <p>Es lo que hará el operador cuando aparezca un {@code SchemaGovernance} (docs/diario/07 §10.4).
 */
public final class SetupProcess {

    /** Las seis familias de eventos de la plataforma: cada una con su topic y su contrato ({@code <familia>.avsc}). */
    public static final List<String> FAMILIES = List.of("schemafacts", "assessments", "rolloutevents", "lineagefacts",
            "topicfacts", "notifications");

    /** Retención de cada familia, como en {@code infra/clusters/<cluster>/topics/}: los hechos no caducan. */
    private static final Map<String, String> RETENTION = Map.of("notifications", "7776000000");

    private static final String CT = "application/vnd.schemaregistry.v1+json";
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private SetupProcess() {
    }

    public static void run(ProcessConfig cfg, Path contracts) {
        int partitions = cfg.settings().integer("setup.partitions", 3);
        short replicas = (short) cfg.settings().integer("setup.replicas", 1);
        try (Admin admin = Admin.create(cfg.kafkaClient())) {
            for (String f : FAMILIES) {
                String topic = topic(cfg, f);
                NewTopic t = new NewTopic(topic, partitions, replicas).configs(Map.of("cleanup.policy", "delete",
                        "retention.ms", RETENTION.getOrDefault(f, "-1")));
                try {
                    admin.createTopics(List.of(t)).all().get();
                    System.out.println("topic creado: " + topic);
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof TopicExistsException)) {
                        throw new IllegalStateException("no se pudo crear " + topic, e.getCause());
                    }
                    System.out.println("topic ya existía: " + topic);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        registerContracts(cfg, contracts).forEach((subject, id) ->
                System.out.println("contrato registrado: " + subject + " {\"id\":" + id + "}"));
    }

    /**
     * Registra el contrato de cada familia con {@code FORWARD_TRANSITIVE} y devuelve subject → schema id. Idempotente:
     * el mismo contrato da el mismo id. Lo usan {@code setup} y el operador ({@code SchemaGovernance}).
     */
    public static Map<String, Integer> registerContracts(ProcessConfig cfg, Path contracts) {
        Map<String, Integer> ids = new java.util.LinkedHashMap<>();
        for (String f : FAMILIES) {
            String subject = topic(cfg, f) + "-value";
            send(cfg, "PUT", "/config/" + subject, "{\"compatibility\":\"FORWARD_TRANSITIVE\"}");
            String body = send(cfg, "POST", "/subjects/" + subject + "/versions",
                    "{\"schema\":" + quote(read(contracts.resolve(f + ".avsc"))) + "}");
            var m = java.util.regex.Pattern.compile("\"id\"\\s*:\\s*(\\d+)").matcher(body);
            if (!m.find()) {
                throw new IllegalStateException("respuesta inesperada del SR para " + subject + ": " + body);
            }
            ids.put(subject, Integer.parseInt(m.group(1)));
        }
        return ids;
    }

    public static String topic(ProcessConfig cfg, String family) {
        return topic(cfg.cluster(), family);
    }

    public static String topic(String cluster, String family) {
        return cluster + ".platform." + family + ".v1";
    }

    private static String read(Path p) {
        try {
            return Files.readString(p);
        } catch (IOException e) {
            throw new IllegalStateException("no se encuentra el contrato " + p, e);
        }
    }

    /** Texto → literal JSON (el esquema va como cadena dentro del cuerpo). */
    static String quote(String s) {
        StringBuilder b = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (c < 0x20) {
                        b.append("\\u%04x".formatted((int) c));
                    } else {
                        b.append(c);
                    }
                }
            }
        }
        return b.append('"').toString();
    }

    private static String send(ProcessConfig cfg, String method, String path, String body) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(cfg.schemaRegistryUrl() + path))
                    .header("Content-Type", CT).method(method, HttpRequest.BodyPublishers.ofString(body)).build();
            HttpResponse<String> res = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() / 100 != 2) {
                throw new IllegalStateException(method + " " + path + " -> " + res.statusCode() + " " + res.body());
            }
            return res.body();
        } catch (IOException e) {
            throw new IllegalStateException(method + " " + path, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
