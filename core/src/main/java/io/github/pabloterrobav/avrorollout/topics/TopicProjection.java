package io.github.pabloterrobav.avrorollout.topics;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import platform.schemaecosystem.v1.topicfacts.ConfigChange;
import platform.schemaecosystem.v1.topicfacts.EventHeader;
import platform.schemaecosystem.v1.topicfacts.EventSource;
import platform.schemaecosystem.v1.topicfacts.SubjectRef;
import platform.schemaecosystem.v1.topicfacts.TopicConfigChanged;
import platform.schemaecosystem.v1.topicfacts.TopicCreated;
import platform.schemaecosystem.v1.topicfacts.TopicDeleted;
import platform.schemaecosystem.v1.topicfacts.TopicFact;
import platform.schemaecosystem.v1.topicfacts.TopicFactType;
import platform.schemaecosystem.v1.topicfacts.TopicPartitionsIncreased;
import platform.schemaecosystem.v1.topicfacts.TopicVia;

/**
 * Ciclo de vida de los tenant topics como proyección (docs/diario/04 §7, familia topicfacts): compara cada foto del
 * AdminClient con lo ya publicado y emite <b>solo los cambios</b>. Estado = fold de los hechos ({@link #seed}), así
 * que un reinicio retoma donde estaba y una foto idéntica no emite nada (mismo principio que D-59).
 *
 * <p>Solo observa topics con la nomenclatura de tenant ({@link TopicNames}). Lo que NO sabe: quién creó o borró el
 * topic ({@code createdBy}/{@code deletedBy} son null hasta que un operador lo informe) ni cuándo exactamente: el
 * hecho lleva el momento de la foto. Si el topic ya existía en la primera foto, {@code baseline = true}.
 */
public final class TopicProjection {

    /** Lo que se ve de un topic: particiones, factor de replicación y configuración propia (no la heredada). */
    public record TopicInfo(int partitions, int replicationFactor, Map<String, String> configs) {
    }

    private static final class State {
        boolean exists;
        int partitions;
        Map<String, String> configs = new TreeMap<>();
        int seq;
    }

    private final String cluster;
    private final String version;
    private final Map<String, State> topics = new TreeMap<>();
    private boolean seededAny;

    public TopicProjection(String cluster, String componentVersion) {
        this.cluster = cluster;
        this.version = componentVersion;
    }

    // ---- consultas ----------------------------------------------------------------------------

    /** Tenant topics vigentes y sus particiones. */
    public Map<String, Integer> live() {
        Map<String, Integer> out = new TreeMap<>();
        topics.forEach((t, s) -> {
            if (s.exists) {
                out.put(t, s.partitions);
            }
        });
        return out;
    }

    public Map<String, String> configsOf(String topic) {
        State s = topics.get(topic);
        return s == null ? Map.of() : Map.copyOf(s.configs);
    }

    // ---- fold ---------------------------------------------------------------------------------

    public void seed(TopicFact f) {
        seededAny = true;
        State s = topics.computeIfAbsent(f.getTopic(), x -> new State());
        switch (f.getHeader().getEventType()) {
            case TOPIC_CREATED -> {
                s.exists = true;
                s.partitions = f.getTopicCreated().getPartitions();
                s.configs = new TreeMap<>(f.getTopicCreated().getConfigs());
                s.seq++;
            }
            case TOPIC_DELETED -> {
                s.exists = false;
                s.seq++;
            }
            case TOPIC_CONFIG_CHANGED -> {
                f.getTopicConfigChanged().getChanges().forEach((k, c) -> {
                    if (c.getTo() == null) {
                        s.configs.remove(k);
                    } else {
                        s.configs.put(k, c.getTo());
                    }
                });
                s.seq++;
            }
            case TOPIC_PARTITIONS_INCREASED -> {
                s.partitions = f.getTopicPartitionsIncreased().getTo();
                s.seq++;
            }
            default -> { }
        }
    }

    // ---- observación --------------------------------------------------------------------------

    public List<TopicFact> observe(Map<String, TopicInfo> snapshot, Instant now) {
        List<TopicFact> out = new ArrayList<>();
        boolean baseline = !seededAny;
        Map<String, TopicInfo> tenant = new TreeMap<>();
        snapshot.forEach((t, i) -> {
            if (TopicNames.parse(cluster, t).isPresent()) {
                tenant.put(t, i);
            }
        });
        for (var e : tenant.entrySet()) {
            String topic = e.getKey();
            TopicInfo info = e.getValue();
            State s = topics.computeIfAbsent(topic, x -> new State());
            String subject = TopicNames.parse(cluster, topic).orElseThrow().subjectName();
            String t = TopicNames.parse(cluster, topic).orElseThrow().tenant();
            if (!s.exists) {
                s.exists = true;
                s.partitions = info.partitions();
                s.configs = new TreeMap<>(info.configs());
                s.seq++;
                var body = TopicCreated.newBuilder().setTenant(t).setPartitions(info.partitions())
                        .setReplicationFactor(info.replicationFactor()).setConfigs(new TreeMap<>(info.configs()))
                        .setCreatedBy(null).setVia(TopicVia.ADMIN_POLL).setBaseline(baseline).build();
                out.add(fact(TopicFactType.TOPIC_CREATED, subject, topic, s.seq, now, b -> b.setTopicCreated(body)));
                continue;
            }
            if (info.partitions() > s.partitions) {
                var body = TopicPartitionsIncreased.newBuilder().setTenant(t).setFrom(s.partitions)
                        .setTo(info.partitions()).build();
                s.partitions = info.partitions();
                s.seq++;
                out.add(fact(TopicFactType.TOPIC_PARTITIONS_INCREASED, subject, topic, s.seq, now,
                        b -> b.setTopicPartitionsIncreased(body)));
            }
            Map<String, ConfigChange> changes = new TreeMap<>();
            for (String k : new TreeSet<>(union(s.configs, info.configs()))) {
                String from = s.configs.get(k);
                String to = info.configs().get(k);
                if (from == null ? to != null : !from.equals(to)) {
                    changes.put(k, ConfigChange.newBuilder().setFrom(from).setTo(to).build());
                }
            }
            if (!changes.isEmpty()) {
                s.configs = new TreeMap<>(info.configs());
                s.seq++;
                var body = TopicConfigChanged.newBuilder().setTenant(t).setChanges(changes).build();
                out.add(fact(TopicFactType.TOPIC_CONFIG_CHANGED, subject, topic, s.seq, now,
                        b -> b.setTopicConfigChanged(body)));
            }
        }
        for (var e : topics.entrySet()) {
            if (e.getValue().exists && !tenant.containsKey(e.getKey())) {
                State s = e.getValue();
                s.exists = false;
                s.seq++;
                var p = TopicNames.parse(cluster, e.getKey()).orElseThrow();
                var body = TopicDeleted.newBuilder().setTenant(p.tenant()).setDeletedBy(null).setVia(TopicVia.ADMIN_POLL).build();
                out.add(fact(TopicFactType.TOPIC_DELETED, p.subjectName(), e.getKey(), s.seq, now, b -> b.setTopicDeleted(body)));
            }
        }
        return out;
    }

    private static TreeSet<String> union(Map<String, String> a, Map<String, String> b) {
        TreeSet<String> k = new TreeSet<>(a.keySet());
        k.addAll(b.keySet());
        return k;
    }

    private TopicFact fact(TopicFactType type, String subjectName, String topic, int seq, Instant now,
                           Consumer<TopicFact.Builder> slot) {
        String id = EventIds.v5(cluster + "/topic/" + type + "/" + topic + "/" + seq);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(type).setOccurredAt(now).setObservedAt(now)
                .setSource(EventSource.newBuilder().setComponent("avro-topics").setInstance(cluster).setVersion(version).build())
                .setSourcePosition(null).setCorrelationId(null).setCausationId(null).build();
        var ref = SubjectRefs.of(cluster, subjectName);
        var b = TopicFact.newBuilder().setHeader(header).setSubjectName(subjectName).setTopic(topic)
                .setSubjectRef(SubjectRef.newBuilder().setCluster(ref.getCluster()).setDomain(ref.getDomain())
                        .setSubject(ref.getSubject()).setMajorVersion(ref.getMajorVersion()).build());
        slot.accept(b);
        return b.build();
    }
}
