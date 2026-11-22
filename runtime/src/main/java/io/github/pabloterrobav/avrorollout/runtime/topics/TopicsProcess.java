package io.github.pabloterrobav.avrorollout.runtime.topics;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import io.github.pabloterrobav.avrorollout.runtime.Build;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.EventPublisher;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.TopicReader;
import io.github.pabloterrobav.avrorollout.topics.TopicProjection;
import io.github.pabloterrobav.avrorollout.topics.TopicProjection.TopicInfo;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import platform.schemaecosystem.v1.topicfacts.TopicFact;

/**
 * Poller de topics (opción D, identidad {@code avro-topics}): foto de los tenant topics con el AdminClient (solo
 * metadata: Describe y DescribeConfigs, sin lectura de datos) y publicación de los cambios como {@code topicfacts}.
 */
public final class TopicsProcess {

    private TopicsProcess() {
    }

    public static void run(ProcessConfig cfg) {
        TopicProjection projection = new TopicProjection(cfg.cluster(), Build.VERSION);
        readFacts(cfg).forEach(projection::seed);
        Map<String, TopicInfo> snapshot = snapshot(cfg);
        List<TopicFact> facts = projection.observe(snapshot, Instant.now());
        try (var producer = EventPublisher.to(Clients.topicProducer(cfg), cfg.topicFactsTopic())) {
            for (TopicFact f : facts) {
                var md = producer.publish(key(f), f);
                System.out.printf("p%d@%d | %s | %s | %s%n", md.partition(), md.offset(), f.getHeader().getEventType(),
                        f.getTopic(), what(f));
            }
        }
        System.out.printf("%d tenant topics vistos; %d hechos de topics nuevos%n", snapshot.size(), facts.size());
    }

    public static void list(ProcessConfig cfg) {
        TopicProjection p = new TopicProjection(cfg.cluster(), Build.VERSION);
        List<TopicFact> facts = readFacts(cfg);
        facts.forEach(p::seed);
        if (facts.isEmpty()) {
            System.out.println("(sin hechos de topics todavía: make topics-run)");
        }
        p.live().forEach((t, parts) -> System.out.printf("%-48s %d particiones  %s%n", t, parts, p.configsOf(t)));
        System.out.println("-- historia");
        for (TopicFact f : facts) {
            System.out.printf("%s  %-26s %s  %s%n", f.getHeader().getOccurredAt(), f.getHeader().getEventType(),
                    f.getTopic(), what(f));
        }
    }

    // ---- foto -----------------------------------------------------------------------------------

    static Map<String, TopicInfo> snapshot(ProcessConfig cfg) {
        try (Admin admin = Admin.create(cfg.kafka())) {
            Set<String> names = admin.listTopics().names().get();
            List<String> tenant = names.stream().filter(t -> TopicNames.parse(cfg.cluster(), t).isPresent()).sorted().toList();
            Map<String, TopicInfo> out = new TreeMap<>();
            if (tenant.isEmpty()) {
                return out;
            }
            var described = admin.describeTopics(tenant).allTopicNames().get();
            List<ConfigResource> resources = tenant.stream().map(t -> new ConfigResource(ConfigResource.Type.TOPIC, t)).toList();
            var configs = admin.describeConfigs(resources).all().get();
            for (String t : tenant) {
                var d = described.get(t);
                int rf = d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
                Map<String, String> own = new TreeMap<>();
                for (ConfigEntry e : configs.get(new ConfigResource(ConfigResource.Type.TOPIC, t)).entries()) {
                    if (e.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG && e.value() != null) {
                        own.put(e.name(), e.value());
                    }
                }
                out.put(t, new TopicInfo(d.partitions().size(), rf, own));
            }
            return out;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("No se pudo leer la metadata de topics: " + e.getCause(), e.getCause());
        }
    }

    // ---- hechos publicados ----------------------------------------------------------------------

    private static List<TopicFact> readFacts(ProcessConfig cfg) {
        List<TopicFact> out = new ArrayList<>(TopicReader.values(Clients.topicConsumer(cfg), cfg.topicFactsTopic()));
        // Misma clave (subject) = misma partición = orden conservado; el sort estable respeta ese orden.
        out.sort(Comparator.comparingLong(f -> f.getHeader().getOccurredAt().toEpochMilli()));
        return out;
    }

    private static String key(TopicFact f) {
        return SubjectRefs.key(SubjectRefs.of(f.getSubjectRef().getCluster(), f.getSubjectName()), f.getSubjectName());
    }

    private static String what(TopicFact f) {
        if (f.getTopicCreated() != null) {
            var c = f.getTopicCreated();
            return c.getPartitions() + " particiones" + (c.getBaseline() ? " (ya existía)" : "") + " " + c.getConfigs();
        }
        if (f.getTopicDeleted() != null) {
            return "borrado";
        }
        if (f.getTopicPartitionsIncreased() != null) {
            return f.getTopicPartitionsIncreased().getFrom() + " -> " + f.getTopicPartitionsIncreased().getTo();
        }
        if (f.getTopicConfigChanged() != null) {
            Map<String, String> m = new HashMap<>();
            f.getTopicConfigChanged().getChanges().forEach((k, c) -> m.put(k, c.getFrom() + "->" + c.getTo()));
            return new TreeMap<>(m).toString();
        }
        return "";
    }
}
