package io.github.pabloterrobav.avrorollout.assessor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.EventHeader;
import platform.schemaecosystem.v1.assessments.EventSource;
import platform.schemaecosystem.v1.assessments.PolicyViolation;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.assessments.Severity;
import platform.schemaecosystem.v1.assessments.SubjectRef;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.topicfacts.TopicFact;

/**
 * Juicios sobre el ciclo de vida de los tenant topics ({@code topicfacts}) cruzado con el lineage y los rollouts:
 *
 * <ul>
 *   <li>{@code TOPIC_DELETED_WITH_CONSUMERS} (WARNING): se borra un topic con consumer groups aún vinculados a su tenant.</li>
 *   <li>{@code TENANT_ADDED_DURING_ROLLOUT} (WARNING): aparece un tenant nuevo (no es la foto inicial) mientras hay un
 *       rollout abierto del subject: sus consumidores pueden no figurar entre los participantes.</li>
 *   <li>{@code UNBOUNDED_RETENTION} (INFO): {@code retention.ms = -1}. Las versiones antiguas nunca salen del wire y el
 *       suelo real no puede subir (docs/diario/05 §6u).</li>
 * </ul>
 *
 * <p>Función pura sobre hechos, en orden de momento: los hechos de lineage ({@link #onLineageFact}) solo actualizan el
 * estado de consumidores; los de topics ({@link #onTopicFact}) producen juicios. No cambia el ruleset (D-92).
 */
public final class TopicAssessor {

    private static final String COMPONENT = "avro-assessor";

    private final String cluster;
    private final String version;
    private final RolloutCoverage coverage;
    /** subject → group → tenants con los que está vinculado ahora. */
    private final Map<String, Map<String, Set<String>>> consumers = new HashMap<>();

    public TopicAssessor(String cluster, String componentVersion, RolloutCoverage coverage) {
        this.cluster = cluster;
        this.version = componentVersion;
        this.coverage = coverage;
    }

    public void onLineageFact(LineageFact f) {
        switch (f.getHeader().getEventType()) {
            case CONSUMER_GROUP_ATTACHED -> consumers.computeIfAbsent(f.getSubjectName(), s -> new HashMap<>())
                    .put(f.getConsumerGroupAttached().getGroup(), new TreeSet<>(f.getConsumerGroupAttached().getTenants()));
            case CONSUMER_GROUP_DETACHED -> consumers.computeIfAbsent(f.getSubjectName(), s -> new HashMap<>())
                    .remove(f.getConsumerGroupDetached().getGroup());
            default -> { }
        }
    }

    public List<SchemaAssessment> onTopicFact(TopicFact f, long observedAt) {
        List<SchemaAssessment> out = new ArrayList<>();
        String subject = f.getSubjectName();
        switch (f.getHeader().getEventType()) {
            case TOPIC_CREATED -> {
                var c = f.getTopicCreated();
                if (!c.getBaseline() && coverage.activeRollout(subject, f.getHeader().getOccurredAt()).isPresent()) {
                    out.add(violation(f, observedAt, "TENANT_ADDED_DURING_ROLLOUT", Severity.WARNING,
                            "el tenant %s aparece mientras hay un rollout abierto de %s: sus consumidores pueden no ser participantes"
                                    .formatted(c.getTenant(), subject),
                            Map.of("tenant", c.getTenant(), "topic", f.getTopic(),
                                    "rolloutId", coverage.activeRollout(subject, f.getHeader().getOccurredAt()).orElse(""))));
                }
                if ("-1".equals(c.getConfigs().get("retention.ms"))) {
                    out.add(unbounded(f, observedAt, c.getTenant()));
                }
            }
            case TOPIC_CONFIG_CHANGED -> {
                var c = f.getTopicConfigChanged();
                var r = c.getChanges().get("retention.ms");
                if (r != null && "-1".equals(r.getTo())) {
                    out.add(unbounded(f, observedAt, c.getTenant()));
                }
            }
            case TOPIC_DELETED -> {
                String tenant = f.getTopicDeleted().getTenant();
                List<String> groups = new ArrayList<>();
                new TreeSet<>(consumers.getOrDefault(subject, Map.of()).keySet()).forEach(g -> {
                    if (consumers.get(subject).get(g).contains(tenant)) {
                        groups.add(g);
                    }
                });
                if (!groups.isEmpty()) {
                    out.add(violation(f, observedAt, "TOPIC_DELETED_WITH_CONSUMERS", Severity.WARNING,
                            "se borra %s mientras %s siguen vinculados a ese tenant".formatted(f.getTopic(), groups),
                            Map.of("tenant", tenant, "topic", f.getTopic(), "groups", String.join(",", groups))));
                }
            }
            default -> { }
        }
        return out;
    }

    private SchemaAssessment unbounded(TopicFact f, long observedAt, String tenant) {
        return violation(f, observedAt, "UNBOUNDED_RETENTION", Severity.INFO,
                "%s tiene retention.ms = -1: las versiones antiguas no salen nunca del wire y el suelo real no puede subir"
                        .formatted(f.getTopic()), Map.of("tenant", tenant, "topic", f.getTopic()));
    }

    private SchemaAssessment violation(TopicFact f, long observedAt, String ruleId, Severity sev, String message,
                                       Map<String, String> details) {
        var h = f.getHeader();
        String id = EventIds.v5(cluster + "/assess/" + AssessmentEngine.RULESET_VERSION + "/" + h.getEventId() + "/" + ruleId);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(AssessmentType.POLICY_VIOLATION_DETECTED)
                .setOccurredAt(h.getOccurredAt()).setObservedAt(Instant.ofEpochMilli(observedAt))
                .setSource(EventSource.newBuilder().setComponent(COMPONENT).setInstance(cluster).setVersion(version).build())
                .setSourcePosition(null).setCorrelationId(null).setCausationId(h.getEventId()).build();
        var s = f.getSubjectRef();
        var ref = SubjectRef.newBuilder().setCluster(s.getCluster()).setDomain(s.getDomain()).setSubject(s.getSubject())
                .setMajorVersion(s.getMajorVersion()).build();
        var body = PolicyViolation.newBuilder().setRuleId(ruleId).setSeverity(sev).setMessage(message).setVersion(null)
                .setDetails(details).build();
        return SchemaAssessment.newBuilder().setHeader(header).setSubjectRef(ref).setSubjectName(f.getSubjectName())
                .setBasedOn(List.of(h.getEventId())).setRulesetVersion(AssessmentEngine.RULESET_VERSION)
                .setPolicyViolation(body).build();
    }
}
