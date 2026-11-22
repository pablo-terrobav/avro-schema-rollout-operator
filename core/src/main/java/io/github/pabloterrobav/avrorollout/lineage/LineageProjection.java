package io.github.pabloterrobav.avrorollout.lineage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import platform.schemaecosystem.v1.lineagefacts.AttachVia;
import platform.schemaecosystem.v1.lineagefacts.ConsumerGroupAttached;
import platform.schemaecosystem.v1.lineagefacts.ConsumerGroupDetached;
import platform.schemaecosystem.v1.lineagefacts.EventHeader;
import platform.schemaecosystem.v1.lineagefacts.EventSource;
import platform.schemaecosystem.v1.lineagefacts.Evidence;
import platform.schemaecosystem.v1.lineagefacts.EvidenceMethod;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.lineagefacts.LineageFactType;
import platform.schemaecosystem.v1.lineagefacts.ProducerEvidenceObserved;
import platform.schemaecosystem.v1.lineagefacts.ProducerEvidenceWithdrawn;
import platform.schemaecosystem.v1.lineagefacts.SubjectRef;

/**
 * Lineage como proyección (docs/diario/01 §2, docs/diario/04 §7): compara cada {@link Snapshot} de metadata con lo que ya se
 * sabe y emite <b>solo los cambios</b>. El estado es el fold de los hechos publicados ({@link #seed}), así que un
 * reinicio retoma donde estaba y una foto idéntica no produce nada (mismo principio que el Watcher, D-59).
 *
 * <p>Es observación, no certeza: cada hecho lleva {@code confidence} y {@code evidence}. Lo que NO se puede ver con
 * metadata nativa (consumidores con {@code assign()} y sin commits, qué versión del esquema lee cada uno) queda
 * fuera y está documentado como límite (docs/diario/01 §2.1).
 */
public final class LineageProjection {

    /** Confianza por método (docs/diario/04: los hechos inferidos llevan confidence 0–1). */
    static final double CONF_ASSIGNMENT = 0.95;
    static final double CONF_COMMITTED = 0.70;
    static final double CONF_ACL = 0.50;
    static final double CONF_DESCRIBE_PRODUCERS = 0.80;

    private static final class Rel {
        boolean active;
        String via; // ASSIGNMENT | COMMITTED_OFFSETS | (método de productor)
        Set<String> tenants = new TreeSet<>();
        int seq;
    }

    private record Desired(String via, Set<String> tenants, String state, List<Evidence> evidence, double confidence,
                           String subject, String who, EvidenceMethod method) {
    }

    private final String cluster;
    private final String version;
    private final Map<String, Rel> consumers = new TreeMap<>();
    private final Map<String, Rel> producers = new TreeMap<>();

    public LineageProjection(String cluster, String componentVersion) {
        this.cluster = cluster;
        this.version = componentVersion;
    }

    // ---- consultas ----------------------------------------------------------------------------

    /** Consumer groups hoy relacionados con el subject (asignados o con offsets). */
    public Set<String> attachedGroups(String subjectName) {
        Set<String> out = new TreeSet<>();
        consumers.forEach((k, r) -> {
            if (r.active && k.startsWith(subjectName + "\u0000")) {
                out.add(k.substring(subjectName.length() + 1));
            }
        });
        return out;
    }

    /** Groups que han estado vinculados alguna vez al subject (vigentes o ya desvinculados). */
    public Set<String> knownGroups(String subjectName) {
        Set<String> out = new TreeSet<>();
        consumers.forEach((k, r) -> {
            if (k.startsWith(subjectName + "\u0000")) {
                out.add(k.substring(subjectName.length() + 1));
            }
        });
        return out;
    }

    /** Todos los subjects con algún group relacionado. */
    public Set<String> subjectsWithConsumers() {
        Set<String> out = new TreeSet<>();
        consumers.forEach((k, r) -> {
            if (r.active) {
                out.add(k.substring(0, k.indexOf('\u0000')));
            }
        });
        return out;
    }

    /** Identidades con evidencia vigente de producir en el subject, como {@code identidad (MÉTODO)}. */
    public Set<String> producerEvidence(String subjectName) {
        Set<String> out = new TreeSet<>();
        producers.forEach((k, r) -> {
            String[] p = k.split("\u0000");
            if (r.active && p[0].equals(subjectName)) {
                out.add(p[2] + " (" + p[1] + ")");
            }
        });
        return out;
    }

    // ---- fold de hechos publicados --------------------------------------------------------------

    /** Aplica un hecho ya publicado (en orden). Es lo que permite retomar tras un reinicio. */
    public void seed(LineageFact f) {
        switch (f.getHeader().getEventType()) {
            case CONSUMER_GROUP_ATTACHED -> {
                var a = f.getConsumerGroupAttached();
                Rel r = consumers.computeIfAbsent(key(f.getSubjectName(), a.getGroup()), x -> new Rel());
                r.active = true;
                r.via = a.getVia().name();
                r.tenants = new TreeSet<>(a.getTenants());
                r.seq++;
            }
            case CONSUMER_GROUP_DETACHED -> {
                Rel r = consumers.computeIfAbsent(key(f.getSubjectName(), f.getConsumerGroupDetached().getGroup()),
                        x -> new Rel());
                r.active = false;
                r.seq++;
            }
            case PRODUCER_EVIDENCE_OBSERVED -> {
                var p = f.getProducerEvidenceObserved();
                Rel r = producers.computeIfAbsent(key(f.getSubjectName(), p.getMethod().name(), p.getIdentity()),
                        x -> new Rel());
                r.active = true;
                r.tenants = new TreeSet<>(p.getTenants());
                r.seq++;
            }
            case PRODUCER_EVIDENCE_WITHDRAWN -> {
                var p = f.getProducerEvidenceWithdrawn();
                Rel r = producers.computeIfAbsent(key(f.getSubjectName(), p.getMethod().name(), p.getIdentity()),
                        x -> new Rel());
                r.active = false;
                r.seq++;
            }
            default -> { }
        }
    }

    // ---- observación ----------------------------------------------------------------------------

    /** Compara la foto con el estado conocido: devuelve (y aplica) solo lo que cambió. */
    public List<LineageFact> observe(Snapshot s, Instant now) {
        List<LineageFact> out = new ArrayList<>();
        diffConsumers(desiredConsumers(s), now, out);
        diffProducers(desiredProducers(s), now, out);
        return out;
    }

    private List<Desired> desiredConsumers(Snapshot s) {
        List<Desired> out = new ArrayList<>();
        for (Snapshot.Group g : s.groups()) {
            Map<String, Set<String>> assigned = bySubject(g.assigned());
            Map<String, Set<String>> committed = bySubject(g.committed());
            Set<String> subjects = new TreeSet<>(assigned.keySet());
            subjects.addAll(committed.keySet());
            for (String subject : subjects) {
                boolean live = assigned.containsKey(subject);
                Set<String> tenants = new TreeSet<>(assigned.getOrDefault(subject, Set.of()));
                tenants.addAll(committed.getOrDefault(subject, Set.of()));
                List<Evidence> ev = new ArrayList<>();
                ev.add(Evidence.newBuilder().setMethod("describeConsumerGroups")
                        .setDetail("estado " + g.state() + ", partitions asignadas en " + assigned.getOrDefault(subject, Set.of()))
                        .build());
                ev.add(Evidence.newBuilder().setMethod("listConsumerGroupOffsets")
                        .setDetail("offsets confirmados en " + committed.getOrDefault(subject, Set.of())).build());
                out.add(new Desired(live ? "ASSIGNMENT" : "COMMITTED_OFFSETS", tenants, g.state(), ev,
                        live ? CONF_ASSIGNMENT : CONF_COMMITTED, subject, g.groupId(), null));
            }
        }
        return out;
    }

    private List<Desired> desiredProducers(Snapshot s) {
        List<Desired> out = new ArrayList<>();
        // ACL: quién PUEDE escribir en topics de este subject (productor potencial)
        Map<String, Map<String, Set<String>>> acl = new TreeMap<>(); // principal → subject → tenants
        Map<String, List<String>> aclEvidence = new TreeMap<>();
        for (Snapshot.Acl a : s.acls()) {
            for (String topic : s.topics()) {
                if (!matches(a, topic)) {
                    continue;
                }
                Optional<TopicNames.Parsed> p = TopicNames.parse(cluster, topic);
                if (p.isPresent()) {
                    acl.computeIfAbsent(a.principal(), x -> new TreeMap<>())
                            .computeIfAbsent(p.get().subjectName(), x -> new TreeSet<>()).add(p.get().tenant());
                    aclEvidence.computeIfAbsent(a.principal() + "|" + p.get().subjectName(), x -> new ArrayList<>())
                            .add((a.prefix() ? "prefijo " : "literal ") + a.resource());
                }
            }
        }
        acl.forEach((principal, subjects) -> subjects.forEach((subject, tenants) -> out.add(new Desired("ACL", tenants,
                "", List.of(Evidence.newBuilder().setMethod("describeAcls").setDetail("WRITE permitido por "
                        + new TreeSet<>(aclEvidence.get(principal + "|" + subject))).build()), CONF_ACL, subject,
                principal, EvidenceMethod.ACL))));
        // describeProducers: quién ESCRIBE de verdad (identidad opaca)
        Map<String, Map<String, Set<String>>> real = new TreeMap<>(); // producerId → subject → tenants
        Map<String, Long> last = new TreeMap<>();
        s.producers().forEach((topic, list) -> TopicNames.parse(cluster, topic).ifPresent(p -> list.forEach(pr -> {
            String id = "producerId:" + pr.producerId();
            real.computeIfAbsent(id, x -> new TreeMap<>()).computeIfAbsent(p.subjectName(), x -> new TreeSet<>())
                    .add(p.tenant());
            last.merge(id + "|" + p.subjectName(), pr.lastTimestamp(), Math::max);
        })));
        real.forEach((id, subjects) -> subjects.forEach((subject, tenants) -> out.add(new Desired("DESCRIBE_PRODUCERS",
                tenants, "", List.of(Evidence.newBuilder().setMethod("describeProducers")
                        .setDetail("productor activo, última escritura " + Instant.ofEpochMilli(last.get(id + "|" + subject)))
                        .build()), CONF_DESCRIBE_PRODUCERS, subject, id, EvidenceMethod.DESCRIBE_PRODUCERS))));
        return out;
    }

    private void diffConsumers(List<Desired> desired, Instant now, List<LineageFact> out) {
        Set<String> seen = new TreeSet<>();
        desired.sort(Comparator.comparing((Desired d) -> d.subject()).thenComparing(Desired::who));
        for (Desired d : desired) {
            String k = key(d.subject(), d.who());
            seen.add(k);
            Rel r = consumers.computeIfAbsent(k, x -> new Rel());
            if (r.active && d.via().equals(r.via) && d.tenants().equals(r.tenants)) {
                continue;
            }
            r.active = true;
            r.via = d.via();
            r.tenants = new TreeSet<>(d.tenants());
            r.seq++;
            var body = ConsumerGroupAttached.newBuilder().setGroup(d.who()).setTenants(List.copyOf(d.tenants()))
                    .setVia(AttachVia.valueOf(d.via())).setGroupState(d.state()).setConfidence(d.confidence())
                    .setEvidence(d.evidence()).build();
            out.add(fact(LineageFactType.CONSUMER_GROUP_ATTACHED, d.subject(), d.who() + "/" + r.seq, now,
                    b -> b.setConsumerGroupAttached(body)));
        }
        for (var e : consumers.entrySet()) {
            if (e.getValue().active && !seen.contains(e.getKey())) {
                Rel r = e.getValue();
                String[] p = e.getKey().split("\u0000");
                r.active = false;
                r.seq++;
                out.add(fact(LineageFactType.CONSUMER_GROUP_DETACHED, p[0], p[1] + "/" + r.seq, now,
                        b -> b.setConsumerGroupDetached(ConsumerGroupDetached.newBuilder().setGroup(p[1])
                                .setReason("sin partitions asignadas ni offsets confirmados").build())));
            }
        }
    }

    private void diffProducers(List<Desired> desired, Instant now, List<LineageFact> out) {
        Set<String> seen = new TreeSet<>();
        desired.sort(Comparator.comparing((Desired d) -> d.subject()).thenComparing(d -> d.method().name())
                .thenComparing(Desired::who));
        for (Desired d : desired) {
            String k = key(d.subject(), d.method().name(), d.who());
            seen.add(k);
            Rel r = producers.computeIfAbsent(k, x -> new Rel());
            if (r.active && d.tenants().equals(r.tenants)) {
                continue;
            }
            r.active = true;
            r.tenants = new TreeSet<>(d.tenants());
            r.seq++;
            var body = ProducerEvidenceObserved.newBuilder().setIdentity(d.who()).setTenants(List.copyOf(d.tenants()))
                    .setMethod(d.method()).setConfidence(d.confidence()).setEvidence(d.evidence()).build();
            out.add(fact(LineageFactType.PRODUCER_EVIDENCE_OBSERVED, d.subject(),
                    d.method() + "/" + d.who() + "/" + r.seq, now, b -> b.setProducerEvidenceObserved(body)));
        }
        for (var e : producers.entrySet()) {
            if (e.getValue().active && !seen.contains(e.getKey())) {
                Rel r = e.getValue();
                String[] p = e.getKey().split("\u0000");
                r.active = false;
                r.seq++;
                EvidenceMethod m = EvidenceMethod.valueOf(p[1]);
                out.add(fact(LineageFactType.PRODUCER_EVIDENCE_WITHDRAWN, p[0], m + "/" + p[2] + "/" + r.seq, now,
                        b -> b.setProducerEvidenceWithdrawn(ProducerEvidenceWithdrawn.newBuilder().setIdentity(p[2])
                                .setMethod(m).setReason(m == EvidenceMethod.ACL ? "ya no hay una ACL WRITE que lo permita"
                                        : "el productor ya no figura activo (producerId caducado)").build())));
            }
        }
    }

    // ---- utilidades ---------------------------------------------------------------------------

    private Map<String, Set<String>> bySubject(Set<String> topics) {
        Map<String, Set<String>> m = new TreeMap<>();
        for (String t : topics) {
            TopicNames.parse(cluster, t).ifPresent(p -> m.computeIfAbsent(p.subjectName(), x -> new TreeSet<>()).add(p.tenant()));
        }
        return m;
    }

    private static boolean matches(Snapshot.Acl a, String topic) {
        return a.prefix() ? (a.resource().equals("*") || topic.startsWith(a.resource())) : topic.equals(a.resource());
    }

    private static String key(String... parts) {
        return String.join("\u0000", parts);
    }

    private LineageFact fact(LineageFactType type, String subjectName, String disc, Instant now,
                             java.util.function.Consumer<LineageFact.Builder> slot) {
        String id = EventIds.v5(cluster + "/lineage/" + type + "/" + subjectName + "/" + disc);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(type).setOccurredAt(now).setObservedAt(now)
                .setSource(EventSource.newBuilder().setComponent("avro-lineage").setInstance(cluster).setVersion(version).build())
                .setSourcePosition(null).setCorrelationId(null).setCausationId(null).build();
        var ref = SubjectRefs.of(cluster, subjectName);
        var b = LineageFact.newBuilder().setHeader(header).setSubjectName(subjectName)
                .setSubjectRef(SubjectRef.newBuilder().setCluster(ref.getCluster()).setDomain(ref.getDomain())
                        .setSubject(ref.getSubject()).setMajorVersion(ref.getMajorVersion()).build());
        slot.accept(b);
        return b.build();
    }
}
