package io.github.pabloterrobav.avrorollout.assessor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.ChangeClassification;
import platform.schemaecosystem.v1.assessments.EventHeader;
import platform.schemaecosystem.v1.assessments.EventSource;
import platform.schemaecosystem.v1.assessments.PolicyViolation;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.assessments.Severity;
import platform.schemaecosystem.v1.assessments.SubjectFloorChanged;
import platform.schemaecosystem.v1.assessments.SubjectRef;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;

/**
 * Juicios sobre lo que se ve en el wire (hechos {@code SCHEMA_ID_FIRST_SEEN}/{@code SCHEMA_ID_RETIRED} de
 * lineagefacts), las dos reglas que aplazó D-95:
 *
 * <ul>
 *   <li>{@code PREMATURE_SCHEMA_USE} (CRITICAL): una versión solo compatible hacia atrás aparece en el wire sin que
 *       hubiera un rollout que ya estuviera en READY en ese instante. Complementa a la violación del rollout
 *       ({@code ROLLOUT_VIOLATION_DETECTED}): ésta existe aunque no haya rollout alguno.</li>
 *   <li>{@code SUBJECT_FLOOR_CHANGED}: el suelo real del subject (la versión viva más baja que aún se puede
 *       encontrar en los tenant topics) cambia.</li>
 * </ul>
 *
 * <p>Función pura sobre hechos: mismo historial, mismos juicios (eventIds deterministas). No cambia
 * {@link AssessmentEngine#RULESET_VERSION}: añadir reglas solo rellena (D-92).
 */
public final class WireAssessor {

    /** Lo que el juicio necesita saber de la clasificación de cada versión (lo aporta {@link AssessmentEngine}). */
    public interface VersionClasses {
        /** La clase de {@code vsInUse} de la versión (C-2, docs/diario/08 §8.8). */
        Optional<ChangeClassification> inUseClassOf(String subject, int version);
    }

    private static final String COMPONENT = "avro-assessor";

    private final String cluster;
    private final String version;
    private final VersionClasses classes;
    private final RolloutCoverage coverage;
    /** subject → ("tenant#id" → versión) de los ids vigentes en el wire. */
    private final Map<String, Map<String, Integer>> live = new HashMap<>();
    /** subject → group → tenants con los que está vinculado ahora (para saber a quién afecta un uso prematuro). */
    private final Map<String, Map<String, java.util.Set<String>>> consumers = new HashMap<>();
    /** Último suelo emitido por subject; -1 = ninguno. Ausente = nunca se ha observado. */
    private final Map<String, Integer> floor = new HashMap<>();

    public WireAssessor(String cluster, String componentVersion, VersionClasses classes, RolloutCoverage coverage) {
        this.cluster = cluster;
        this.version = componentVersion;
        this.classes = classes;
        this.coverage = coverage;
    }

    public List<SchemaAssessment> onLineageFact(LineageFact f, long observedAt) {
        List<SchemaAssessment> out = new ArrayList<>();
        String subject = f.getSubjectName();
        switch (f.getHeader().getEventType()) {
            case CONSUMER_GROUP_ATTACHED -> consumers.computeIfAbsent(subject, x -> new HashMap<>())
                    .put(f.getConsumerGroupAttached().getGroup(), new TreeSet<>(f.getConsumerGroupAttached().getTenants()));
            case CONSUMER_GROUP_DETACHED -> consumers.computeIfAbsent(subject, x -> new HashMap<>())
                    .remove(f.getConsumerGroupDetached().getGroup());
            case SCHEMA_ID_FIRST_SEEN -> {
                var a = f.getSchemaIdFirstSeen();
                if (a.getVersion() == null) {
                    break; // id ajeno al subject: no entra en el suelo (juicio aparte, pendiente)
                }
                live.computeIfAbsent(subject, s -> new HashMap<>()).put(a.getTenant() + "#" + a.getSchemaId(), a.getVersion());
                Instant at = a.getFirstSeenAt();
                if (classes.inUseClassOf(subject, a.getVersion()).orElse(null) == ChangeClassification.BACKWARD_ONLY
                        && coverage.readyRollout(subject, a.getVersion(), at).isEmpty()) {
                    var details = new TreeMap<String, String>(Map.of("tenant", a.getTenant(),
                            "schemaId", String.valueOf(a.getSchemaId()), "firstSeenAt", at.toString(),
                            "exhaustive", String.valueOf(a.getExhaustive())));
                    var groups = new TreeSet<String>();
                    consumers.getOrDefault(subject, Map.of()).forEach((g, t) -> {
                        if (t.contains(a.getTenant())) {
                            groups.add(g);
                        }
                    });
                    if (!groups.isEmpty()) {
                        details.put("groups", String.join(",", groups)); // los consumidores a los que afecta
                    }
                    var body = PolicyViolation.newBuilder().setRuleId("PREMATURE_SCHEMA_USE").setSeverity(Severity.CRITICAL)
                            .setMessage("la v%d (solo compatible hacia atrás) ya se escribe en %s sin que ningún rollout estuviera listo (READY)"
                                    .formatted(a.getVersion(), a.getTenant()))
                            .setVersion(a.getVersion())
                            .setDetails(details).build();
                    out.add(build(f, observedAt, AssessmentType.POLICY_VIOLATION_DETECTED, "PREMATURE_SCHEMA_USE")
                            .setPolicyViolation(body).build());
                }
                floorChange(f, observedAt, subject, false, out);
            }
            case SCHEMA_ID_RETIRED -> {
                var a = f.getSchemaIdRetired();
                Map<String, Integer> m = live.get(subject);
                if (m != null) {
                    m.remove(a.getTenant() + "#" + a.getSchemaId());
                }
                floorChange(f, observedAt, subject, true, out);
            }
            default -> { }
        }
        return out;
    }

    private void floorChange(LineageFact f, long observedAt, String subject, boolean retired, List<SchemaAssessment> out) {
        Map<String, Integer> m = live.getOrDefault(subject, Map.of());
        int now = m.values().stream().mapToInt(Integer::intValue).min().orElse(-1);
        Integer before = floor.get(subject);
        if (before != null && before == now) {
            return;
        }
        floor.put(subject, now);
        String reason = before == null ? "FIRST_OBSERVATION" : retired ? "RETIRED_FROM_WIRE" : "VERSION_APPEARED";
        var body = SubjectFloorChanged.newBuilder().setPreviousFloor(before == null || before < 0 ? null : before)
                .setNewFloor(now < 0 ? null : now).setReason(reason)
                .setLiveVersions(new ArrayList<>(new TreeSet<>(m.values()))).build();
        out.add(build(f, observedAt, AssessmentType.SUBJECT_FLOOR_CHANGED, "SUBJECT_FLOOR_CHANGED")
                .setSubjectFloorChanged(body).build());
    }

    private SchemaAssessment.Builder build(LineageFact f, long observedAt, AssessmentType type, String suffix) {
        var h = f.getHeader();
        String id = EventIds.v5(cluster + "/assess/" + AssessmentEngine.RULESET_VERSION + "/" + h.getEventId() + "/" + suffix);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(type).setOccurredAt(h.getOccurredAt())
                .setObservedAt(Instant.ofEpochMilli(observedAt))
                .setSource(EventSource.newBuilder().setComponent(COMPONENT).setInstance(cluster).setVersion(version).build())
                .setSourcePosition(null).setCorrelationId(null).setCausationId(h.getEventId()).build();
        var s = f.getSubjectRef();
        var ref = SubjectRef.newBuilder().setCluster(s.getCluster()).setDomain(s.getDomain()).setSubject(s.getSubject())
                .setMajorVersion(s.getMajorVersion()).build();
        return SchemaAssessment.newBuilder().setHeader(header).setSubjectRef(ref).setSubjectName(f.getSubjectName())
                .setBasedOn(List.of(h.getEventId())).setRulesetVersion(AssessmentEngine.RULESET_VERSION);
    }
}
