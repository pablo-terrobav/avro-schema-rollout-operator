package io.github.pabloterrobav.avrorollout.runtime.lineage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import io.github.pabloterrobav.avrorollout.lineage.LineageProjection;
import io.github.pabloterrobav.avrorollout.lineage.Snapshot;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection;
import io.github.pabloterrobav.avrorollout.runtime.Build;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.EventPublisher;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.TopicReader;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;

/**
 * Lineage nativo (opción B, identidad {@code avro-lineage}): toma una foto de la metadata del cluster con el
 * AdminClient y publica solo los cambios como {@code lineagefacts}. Solo lectura sobre Kafka.
 *
 * <p>Fuentes (docs/diario/01 §2): consumer groups ({@code describeConsumerGroups} + {@code listConsumerGroupOffsets}),
 * ACLs de escritura ({@code describeAcls}: productores potenciales) y {@code describeProducers} (productores
 * activos, sin identidad). {@code -Dlineage.describeProducers=false} desactiva la última: exige permiso de
 * <em>lectura</em> sobre los topics (KIP-664), un privilegio alto.
 */
public final class LineageProcess {

    private LineageProcess() {
    }

    public static void run(ProcessConfig cfg) {
        LineageProjection projection = new LineageProjection(cfg.cluster(), Build.VERSION);
        seed(cfg, projection);
        Snapshot snapshot = snapshot(cfg);
        Instant now = Instant.now();
        List<LineageFact> facts = new ArrayList<>(projection.observe(snapshot, now));
        if (cfg.settings().flag("lineage.wire", true)) {
            WireProjection wire = new WireProjection(cfg.cluster(), Build.VERSION);
            readFacts(cfg).forEach(wire::seed);
            try {
                var samples = WireSampler.sample(cfg, snapshot.topics());
                facts.addAll(wire.observe(samples, WireSampler.idIndex(cfg), snapshot.topics(), now));
            } catch (RuntimeException e) {
                System.err.println("sampler del wire omitido: " + e.getMessage());
            }
        }
        try (var producer = EventPublisher.to(Clients.lineageProducer(cfg), cfg.lineageTopic())) {
            for (LineageFact f : facts) {
                var md = producer.publish(key(f), f);
                System.out.printf("p%d@%d | %s | %s | %s%n", md.partition(), md.offset(), f.getHeader().getEventType(),
                        f.getSubjectName(), who(f));
            }
        }
        System.out.printf("%d groups, %d topics vistos; %d hechos de lineage nuevos%n", snapshot.groups().size(),
                snapshot.topics().size(), facts.size());
    }

    public static void graph(ProcessConfig cfg) {
        LineageProjection p = new LineageProjection(cfg.cluster(), Build.VERSION);
        seed(cfg, p);
        WireProjection wire = new WireProjection(cfg.cluster(), Build.VERSION);
        readFacts(cfg).forEach(wire::seed);
        Set<String> subjects = new TreeSet<>(p.subjectsWithConsumers());
        subjects.addAll(readFacts(cfg).stream().map(LineageFact::getSubjectName).toList());
        if (subjects.isEmpty()) {
            System.out.println("(sin lineage todavía: make lineage-run)");
        }
        for (String s : subjects) {
            System.out.println(s);
            System.out.println("  consumen:  " + (p.attachedGroups(s).isEmpty() ? "-" : p.attachedGroups(s)));
            System.out.println("  producen:  " + (p.producerEvidence(s).isEmpty() ? "-" : p.producerEvidence(s)));
            if (!wire.liveVersions(s).isEmpty()) {
                System.out.println("  en el wire: versiones " + wire.liveVersions(s) + " (suelo observado v" + wire.floor(s).getAsInt() + ")");
            }
        }
    }

    // ---- estado -----------------------------------------------------------------------------------

    /** Lineage vigente de los hechos publicados: subject → groups relacionados. Lo usa el coordinador. */
    public static Map<String, Set<String>> groupsBySubject(ProcessConfig cfg) {
        LineageProjection p = new LineageProjection(cfg.cluster(), Build.VERSION);
        seed(cfg, p);
        Map<String, Set<String>> out = new HashMap<>();
        p.subjectsWithConsumers().forEach(s -> out.put(s, p.attachedGroups(s)));
        return out;
    }

    /** Lo que el sampler ha visto en el wire, de los hechos publicados. Lo usa el coordinador. */
    /** El suelo de un subject en el wire (la versión más baja que sigue en los topics), de los hechos publicados. */
    public static java.util.OptionalInt wireFloor(ProcessConfig cfg, String subjectName) {
        WireProjection w = new WireProjection(cfg.cluster(), Build.VERSION);
        readFacts(cfg).forEach(w::seed);
        return w.floor(subjectName);
    }

    public static io.github.pabloterrobav.avrorollout.rollout.WireEvidence wireEvidence(ProcessConfig cfg) {
        WireProjection w = new WireProjection(cfg.cluster(), Build.VERSION);
        readFacts(cfg).forEach(w::seed);
        return w::firstSeen;
    }

    public static LineageProjection projectionOf(ProcessConfig cfg) {
        LineageProjection p = new LineageProjection(cfg.cluster(), Build.VERSION);
        seed(cfg, p);
        return p;
    }

    private static void seed(ProcessConfig cfg, LineageProjection projection) {
        readFacts(cfg).forEach(projection::seed);
    }

    private static List<LineageFact> readFacts(ProcessConfig cfg) {
        List<LineageFact> out = new ArrayList<>(TopicReader.values(Clients.lineageConsumer(cfg), cfg.lineageTopic()));
        // Misma clave (subject) = misma partición = orden conservado; el sort estable respeta ese orden.
        out.sort(Comparator.comparingLong(f -> f.getHeader().getOccurredAt().toEpochMilli()));
        return out;
    }

    // ---- la foto, con el AdminClient ---------------------------------------------------------------

    static Snapshot snapshot(ProcessConfig cfg) {
        boolean describeProducers = cfg.settings().flag("lineage.describeProducers", true);
        try (Admin admin = Admin.create(cfg.kafka())) {
            Set<String> topics = admin.listTopics().names().get();
            return new Snapshot(topics, groups(admin), acls(admin), describeProducers ? producers(admin, cfg, topics) : Map.of());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("No se pudo leer la metadata del cluster: " + e.getCause(), e.getCause());
        }
    }

    private static List<Snapshot.Group> groups(Admin admin) throws ExecutionException, InterruptedException {
        List<String> ids = admin.listConsumerGroups().all().get().stream().map(l -> l.groupId()).toList();
        List<Snapshot.Group> out = new ArrayList<>();
        for (String id : ids) {
            try {
                var d = admin.describeConsumerGroups(List.of(id)).describedGroups().get(id).get();
                Set<String> assigned = new HashSet<>();
                d.members().forEach(m -> m.assignment().topicPartitions().forEach(tp -> assigned.add(tp.topic())));
                Set<String> committed = new HashSet<>();
                admin.listConsumerGroupOffsets(id).partitionsToOffsetAndMetadata().get()
                        .forEach((tp, om) -> committed.add(tp.topic()));
                out.add(new Snapshot.Group(id, String.valueOf(d.state()), assigned, committed));
            } catch (ExecutionException | RuntimeException e) {
                System.err.println("group " + id + " no se pudo describir (¿no es de consumidores?): " + e.getMessage());
            }
        }
        return out;
    }

    private static List<Snapshot.Acl> acls(Admin admin) throws ExecutionException, InterruptedException {
        var filter = new AclBindingFilter(new ResourcePatternFilter(ResourceType.TOPIC, null, PatternType.ANY),
                AccessControlEntryFilter.ANY);
        List<Snapshot.Acl> out = new ArrayList<>();
        for (var b : admin.describeAcls(filter).values().get()) {
            var op = b.entry().operation();
            if (b.entry().permissionType() == AclPermissionType.ALLOW && (op == AclOperation.WRITE || op == AclOperation.ALL)) {
                boolean prefix = b.pattern().patternType() == PatternType.PREFIXED || b.pattern().name().equals("*");
                out.add(new Snapshot.Acl(b.entry().principal(), b.pattern().name(), prefix));
            }
        }
        return out;
    }

    private static Map<String, List<Snapshot.Producer>> producers(Admin admin, ProcessConfig cfg, Set<String> topics)
            throws ExecutionException, InterruptedException {
        List<String> tenantTopics = topics.stream().filter(t -> TopicNames.parse(cfg.cluster(), t).isPresent()).toList();
        Map<String, List<Snapshot.Producer>> out = new HashMap<>();
        if (tenantTopics.isEmpty()) {
            return out;
        }
        List<TopicPartition> tps = new ArrayList<>();
        admin.describeTopics(tenantTopics).allTopicNames().get().forEach((name, d) -> d.partitions()
                .forEach(p -> tps.add(new TopicPartition(name, p.partition()))));
        var result = admin.describeProducers(tps);
        for (TopicPartition tp : tps) {
            try {
                for (var ps : result.partitionResult(tp).get().activeProducers()) {
                    out.computeIfAbsent(tp.topic(), x -> new ArrayList<>())
                            .add(new Snapshot.Producer(ps.producerId(), ps.producerEpoch(), ps.lastTimestamp()));
                }
            } catch (ExecutionException e) {
                System.err.println("describeProducers " + tp + ": " + e.getCause().getMessage());
            }
        }
        return out;
    }

    private static String key(LineageFact f) {
        return SubjectRefs.key(SubjectRefs.of(f.getSubjectRef().getCluster(), f.getSubjectName()), f.getSubjectName());
    }

    private static String who(LineageFact f) {
        return f.getConsumerGroupAttached() != null ? "group " + f.getConsumerGroupAttached().getGroup() + " "
                + f.getConsumerGroupAttached().getVia() + " " + f.getConsumerGroupAttached().getTenants()
                : f.getConsumerGroupDetached() != null ? "group " + f.getConsumerGroupDetached().getGroup()
                : f.getProducerEvidenceObserved() != null ? f.getProducerEvidenceObserved().getIdentity() + " "
                + f.getProducerEvidenceObserved().getMethod() + " " + f.getProducerEvidenceObserved().getTenants()
                : f.getProducerEvidenceWithdrawn() != null ? f.getProducerEvidenceWithdrawn().getIdentity() + " "
                + f.getProducerEvidenceWithdrawn().getMethod()
                : f.getSchemaIdFirstSeen() != null ? "id " + f.getSchemaIdFirstSeen().getSchemaId() + " v"
                + f.getSchemaIdFirstSeen().getVersion() + " WIRE [" + f.getSchemaIdFirstSeen().getTenant() + "]"
                : f.getSchemaIdRetired() != null ? "id " + f.getSchemaIdRetired().getSchemaId() + " retirado ["
                + f.getSchemaIdRetired().getTenant() + "]" : "";
    }
}
