package io.github.pabloterrobav.avrorollout.lineage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import platform.schemaecosystem.v1.lineagefacts.EventHeader;
import platform.schemaecosystem.v1.lineagefacts.EventSource;
import platform.schemaecosystem.v1.lineagefacts.Evidence;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.lineagefacts.LineageFactType;
import platform.schemaecosystem.v1.lineagefacts.SchemaIdFirstSeen;
import platform.schemaecosystem.v1.lineagefacts.SchemaIdRetired;
import platform.schemaecosystem.v1.lineagefacts.SubjectRef;

/**
 * Sampler del wire como proyección (docs/diario/01 §2.3): qué schema ids hay escritos en cada tenant topic. Emite
 * {@code SCHEMA_ID_FIRST_SEEN} cuando un id aparece por primera vez y {@code SCHEMA_ID_RETIRED} cuando desaparece,
 * pero <b>solo si la lectura fue exhaustiva</b> (toda la retención): con una muestra parcial no se puede afirmar que
 * un id ya no está. Estado = fold de los hechos publicados ({@link #seed}); una muestra idéntica no emite nada.
 */
public final class WireProjection {

    /** Lo muestreado de un tenant topic: id → timestamp más antiguo visto; {@code exhaustive} si se leyó toda la retención. */
    public record TopicSample(Map<Integer, Long> firstTimestamp, boolean exhaustive) {
    }

    /** Versión y huella que los hechos de schemafacts asignan a un schema id dentro de un subject. */
    public record VersionRef(int version, String fingerprint) {
    }

    private static final class Seen {
        boolean active;
        Integer version;
        long firstSeenAt;
        int seq;
    }

    private final String cluster;
    private final String componentVersion;
    // subject \0 tenant \0 id
    private final Map<String, Seen> seen = new TreeMap<>();

    public WireProjection(String cluster, String componentVersion) {
        this.cluster = cluster;
        this.componentVersion = componentVersion;
    }

    // ---- consultas ----------------------------------------------------------------------------

    /** Primer uso en el wire (en cualquier tenant) de la versión del subject, si se ha visto alguna vez. */
    public Optional<Instant> firstSeen(String subjectName, int version) {
        long min = Long.MAX_VALUE;
        for (var e : seen.entrySet()) {
            Seen s = e.getValue();
            if (e.getKey().startsWith(subjectName + "\u0000") && s.version != null && s.version == version) {
                min = Math.min(min, s.firstSeenAt);
            }
        }
        return min == Long.MAX_VALUE ? Optional.empty() : Optional.of(Instant.ofEpochMilli(min));
    }

    /** Versiones del subject con algún id vigente en el wire (las que aún pueden encontrarse los consumidores). */
    public Set<Integer> liveVersions(String subjectName) {
        Set<Integer> out = new java.util.TreeSet<>();
        seen.forEach((k, s) -> {
            if (s.active && s.version != null && k.startsWith(subjectName + "\u0000")) {
                out.add(s.version);
            }
        });
        return out;
    }

    /** Versión más baja con ids vigentes: el suelo real observado (docs/diario/01 §2.3). */
    public OptionalInt floor(String subjectName) {
        return liveVersions(subjectName).stream().mapToInt(Integer::intValue).min();
    }

    // ---- fold ---------------------------------------------------------------------------------

    public void seed(LineageFact f) {
        switch (f.getHeader().getEventType()) {
            case SCHEMA_ID_FIRST_SEEN -> {
                var a = f.getSchemaIdFirstSeen();
                Seen s = seen.computeIfAbsent(key(f.getSubjectName(), a.getTenant(), a.getSchemaId()), x -> new Seen());
                s.active = true;
                s.version = a.getVersion();
                s.firstSeenAt = a.getFirstSeenAt().toEpochMilli();
                s.seq++;
            }
            case SCHEMA_ID_RETIRED -> {
                var a = f.getSchemaIdRetired();
                Seen s = seen.computeIfAbsent(key(f.getSubjectName(), a.getTenant(), a.getSchemaId()), x -> new Seen());
                s.active = false;
                s.seq++;
            }
            default -> {
            }
        }
    }

    // ---- observación --------------------------------------------------------------------------

    /**
     * @param samples tenant topic → lo muestreado
     * @param ids     subject → (schema id → versión), de los hechos de schemafacts
     */
    public List<LineageFact> observe(Map<String, TopicSample> samples, Map<String, Map<Integer, VersionRef>> ids,
                                     Instant now) {
        return observe(samples, ids, null, now);
    }

    /**
     * @param existing todos los topics del cluster en esta foto; si no es null, los ids de un tenant topic que ya no
     *                 existe se retiran (un topic borrado no deja datos en el wire). Null = no se sabe: no se retira nada.
     */
    public List<LineageFact> observe(Map<String, TopicSample> samples, Map<String, Map<Integer, VersionRef>> ids,
                                     Set<String> existing, Instant now) {
        List<LineageFact> out = new ArrayList<>();
        if (existing != null) {
            for (var se : seen.entrySet()) {
                String[] p = se.getKey().split("\u0000");
                String topic = p[0].substring(0, p[0].length() - "-value".length()) + "." + p[1];
                if (se.getValue().active && !existing.contains(topic)) {
                    Seen st = se.getValue();
                    st.active = false;
                    st.seq++;
                    var body = SchemaIdRetired.newBuilder().setTenant(p[1]).setSchemaId(Integer.parseInt(p[2]))
                            .setVersion(st.version).setReason("el topic " + topic + " ya no existe").build();
                    out.add(fact(LineageFactType.SCHEMA_ID_RETIRED, p[0], p[1] + "/" + p[2] + "/" + st.seq, now, now,
                            b -> b.setSchemaIdRetired(body)));
                }
            }
        }
        for (var e : new TreeMap<>(samples).entrySet()) {
            var parsed = TopicNames.parse(cluster, e.getKey());
            if (parsed.isEmpty()) {
                continue;
            }
            String subject = parsed.get().subjectName();
            String tenant = parsed.get().tenant();
            Map<Integer, VersionRef> known = ids.getOrDefault(subject, Map.of());
            TopicSample sample = e.getValue();
            for (var id : new TreeMap<>(sample.firstTimestamp()).entrySet()) {
                Seen s = seen.computeIfAbsent(key(subject, tenant, id.getKey()), x -> new Seen());
                if (s.active) {
                    continue;
                }
                VersionRef v = known.get(id.getKey());
                s.active = true;
                s.version = v == null ? null : v.version();
                s.firstSeenAt = id.getValue();
                s.seq++;
                var body = SchemaIdFirstSeen.newBuilder().setTenant(tenant).setSchemaId(id.getKey())
                        .setVersion(s.version).setFingerprint(v == null ? null : v.fingerprint())
                        .setFirstSeenAt(Instant.ofEpochMilli(id.getValue())).setExhaustive(sample.exhaustive())
                        .setEvidence(List.of(Evidence.newBuilder().setMethod("WIRE_SAMPLE")
                                .setDetail(v == null ? "id sin versión en " + subject + ": posible contrato ajeno"
                                        : "v" + v.version() + " en " + e.getKey()).build()))
                        .build();
                out.add(fact(LineageFactType.SCHEMA_ID_FIRST_SEEN, subject, tenant + "/" + id.getKey() + "/" + s.seq,
                        Instant.ofEpochMilli(id.getValue()), now, b -> b.setSchemaIdFirstSeen(body)));
            }
            if (!sample.exhaustive()) {
                continue;
            }
            for (var se : seen.entrySet()) {
                String[] p = se.getKey().split("\u0000");
                if (se.getValue().active && p[0].equals(subject) && p[1].equals(tenant)
                        && !sample.firstTimestamp().containsKey(Integer.parseInt(p[2]))) {
                    Seen s = se.getValue();
                    s.active = false;
                    s.seq++;
                    var body = SchemaIdRetired.newBuilder().setTenant(tenant).setSchemaId(Integer.parseInt(p[2]))
                            .setVersion(s.version).setReason("ya no aparece en ninguna partición de " + e.getKey()
                                    + " (lectura exhaustiva de la retención)").build();
                    out.add(fact(LineageFactType.SCHEMA_ID_RETIRED, subject, tenant + "/" + p[2] + "/" + s.seq, now, now,
                            b -> b.setSchemaIdRetired(body)));
                }
            }
        }
        return out;
    }

    private static String key(String subject, String tenant, int id) {
        return subject + "\u0000" + tenant + "\u0000" + id;
    }

    private LineageFact fact(LineageFactType type, String subjectName, String disc, Instant occurredAt, Instant now,
                             java.util.function.Consumer<LineageFact.Builder> slot) {
        String id = EventIds.v5(cluster + "/wire/" + type + "/" + subjectName + "/" + disc);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(type).setOccurredAt(occurredAt).setObservedAt(now)
                .setSource(EventSource.newBuilder().setComponent("avro-lineage").setInstance(cluster)
                        .setVersion(componentVersion).build())
                .setSourcePosition(null).setCorrelationId(null).setCausationId(null).build();
        var ref = SubjectRefs.of(cluster, subjectName);
        var b = LineageFact.newBuilder().setHeader(header).setSubjectName(subjectName)
                .setSubjectRef(SubjectRef.newBuilder().setCluster(ref.getCluster()).setDomain(ref.getDomain())
                        .setSubject(ref.getSubject()).setMajorVersion(ref.getMajorVersion()).build());
        slot.accept(b);
        return b.build();
    }
}
