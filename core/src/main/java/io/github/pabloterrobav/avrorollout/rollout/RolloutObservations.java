package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.common.Rulesets;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.Status;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.ChangeClassification;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.rolloutevents.ParticipantAdded;
import platform.schemaecosystem.v1.rolloutevents.RolloutAnnounced;
import platform.schemaecosystem.v1.rolloutevents.RolloutAnomalyDetected;
import platform.schemaecosystem.v1.rolloutevents.RolloutCompleted;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;
import platform.schemaecosystem.v1.rolloutevents.RolloutReleased;
import platform.schemaecosystem.v1.rolloutevents.RolloutViolationDetected;

/**
 * Lo que el coordinador observa sin que nadie se lo ordene: las evaluaciones (el anuncio), el lineage (participantes
 * dinámicos), el wire (violación y liberación) y la monitorización tras liberar (anomalías y cierre).
 */
public final class RolloutObservations {

    /** {@code changeClass}: la de {@code vsInUse} (C-2, docs/diario/08 §8.8), o la de {@code vsLive} si no la trae. */
    private record Observed(String contentFingerprint, ChangeClassification changeClass) {
    }

    private final RolloutProjection projection;
    private final RolloutEvents events;
    private final RolloutPolicy policy;
    /** Clasificaciones vistas en las evaluaciones: "subject#versión" → huella y clase. */
    private final Map<String, Observed> classified = new HashMap<>();

    public RolloutObservations(RolloutProjection projection, RolloutEvents events, RolloutPolicy policy) {
        this.projection = projection;
        this.events = events;
        this.policy = policy;
    }

    /**
     * Una evaluación del motor de assessments. Anuncia un rollout aprobado cuando la ventana de su subject se
     * cierra con una versión BACKWARD_ONLY registrada dentro: es "merge + registro + FORWARD restaurado" (docs/diario/03 §4).
     */
    public List<RolloutEvent> onAssessment(SchemaAssessment a, Instant now) {
        String subject = a.getSubjectName();
        // Solo la versión vigente de las reglas: las de versiones anteriores quedan como historia (D-117).
        if (subject == null || !Rulesets.ASSESSMENTS.equals(a.getRulesetVersion())) {
            return List.of();
        }
        if (a.getSchemaChangeClassified() != null) {
            var c = a.getSchemaChangeClassified();
            var cls = c.getVsInUse() != null ? c.getVsInUse().getChangeClass() : c.getVsLive().getChangeClass();
            classified.put(subject + "#" + c.getVersion(), new Observed(c.getContentFingerprint(), cls));
            return List.of();
        }
        if (a.getHeader().getEventType() != AssessmentType.COMPAT_WINDOW_CLOSED || a.getCompatWindowClosed() == null) {
            return List.of();
        }
        List<Integer> versions = a.getCompatWindowClosed().getVersionsRegistered();
        List<RolloutEvent> out = new ArrayList<>();
        for (RolloutState s : projection.all()) {
            if (s.status() != Status.APPROVED || !s.subjectName().equals(subject)
                    || a.getHeader().getOccurredAt().isBefore(s.requestedAt())) {
                continue;
            }
            for (int i = versions.size() - 1; i >= 0; i--) {
                Observed o = classified.get(subject + "#" + versions.get(i));
                if (o != null && o.changeClass() == ChangeClassification.BACKWARD_ONLY) {
                    int v = versions.get(i);
                    out.addAll(one(events.event(s.rolloutId(), subject, RolloutEventType.ROLLOUT_ANNOUNCED,
                            a.getHeader().getEventId(), a.getHeader().getEventId(), now,
                            b -> b.setRolloutAnnounced(RolloutAnnounced.newBuilder().setVersion(v)
                                    .setContentFingerprint(o.contentFingerprint())
                                    .setAssessmentEventId(a.getHeader().getEventId()).build()))));
                    break;
                }
            }
        }
        return out;
    }

    /**
     * Participantes dinámicos (docs/diario/03 §5): un consumer group que el lineage enlaza al subject después de la petición se
     * añade solo ({@code OBSERVED}), también tras el anuncio, y recibe la notificación con el plazo que quede. Solo en
     * rollouts abiertos antes de {@code READY}: en {@code READY} se deja pasar (no hay transición de vuelta; límite
     * documentado en docs/diario/05 §6p). Un group que se va <b>no</b> se retira solo: queda pendiente hasta confirmar o ser dispensado.
     *
     * @param groupsBySubject groups vigentes por subject, del lineage
     */
    public List<RolloutEvent> observeLineage(Map<String, Set<String>> groupsBySubject, Instant now) {
        List<RolloutEvent> out = new ArrayList<>();
        for (RolloutState s : projection.all()) {
            if (s.status() != Status.APPROVED && s.status() != Status.AWAITING_CONSUMERS && s.status() != Status.OVERDUE) {
                continue;
            }
            for (String group : groupsBySubject.getOrDefault(s.subjectName(), Set.of())) {
                if (!s.participants().containsKey(group)) {
                    out.addAll(one(events.event(s.rolloutId(), s.subjectName(), RolloutEventType.PARTICIPANT_ADDED,
                            group, null, now, b -> b.setParticipantAdded(ParticipantAdded.newBuilder()
                                    .setParticipant(group).setSource("OBSERVED").build()))));
                }
            }
        }
        return out;
    }

    /**
     * Cruza el rollout con el wire (sampler, docs/diario/03 §7). Si la versión anunciada aparece <b>antes de READY</b> es una
     * violación (una vez por rollout; no cambia el estado, el rollout sigue su curso). Si aparece en READY, el
     * productor ha liberado: {@code ROLLOUT_RELEASED} sin que nadie lo comunique ({@code reportedBy = wire-sampler}).
     * Un rollout en RELEASED o terminal no se vuelve a tocar.
     */
    public List<RolloutEvent> observeWire(WireEvidence wire, Instant now) {
        List<RolloutEvent> out = new ArrayList<>();
        for (RolloutState s : projection.all()) {
            if (s.announcedVersion() == null) {
                continue;
            }
            var seen = wire.firstSeen(s.subjectName(), s.announcedVersion());
            if (seen.isEmpty()) {
                continue;
            }
            if (s.status() == Status.READY) {
                out.addAll(one(events.event(s.rolloutId(), s.subjectName(), RolloutEventType.ROLLOUT_RELEASED, "wire",
                        null, now, b -> b.setRolloutReleased(RolloutReleased.newBuilder().setReportedBy("wire-sampler")
                                .setVersion(s.announcedVersion()).build()))));
            } else if ((s.status() == Status.AWAITING_CONSUMERS || s.status() == Status.OVERDUE) && s.violationAt() == null) {
                List<String> pending = s.pending();
                out.addAll(one(events.event(s.rolloutId(), s.subjectName(), RolloutEventType.ROLLOUT_VIOLATION_DETECTED,
                        String.valueOf(s.announcedVersion()), null, now, b -> b.setRolloutViolationDetected(
                                RolloutViolationDetected.newBuilder()
                                        .setVersion(s.announcedVersion()).setFirstSeenAt(seen.get())
                                        .setStatus(s.status().name()).setPending(pending).build()))));
            }
        }
        return out;
    }

    /**
     * Monitorización tras la liberación (docs/diario/03 §7). Para cada rollout {@code RELEASED}: un participante con lag por
     * encima del umbral o cuyo group ya no está vinculado es una anomalía (una por participante y rollout). Cuando
     * pasa la ventana sin anomalías, el rollout se completa solo ({@code completedBy = monitoring}); con anomalías
     * lo decide una persona (complete o rollback). Los participantes sin dato (no son groups) no se evalúan.
     *
     * @param healthByRollout rolloutId → participante → salud
     */
    public List<RolloutEvent> observeMonitoring(Map<String, Map<String, GroupHealth>> healthByRollout, Instant now) {
        List<RolloutEvent> out = new ArrayList<>();
        for (RolloutState s : projection.all()) {
            if (s.status() != Status.RELEASED) {
                continue;
            }
            var health = healthByRollout.getOrDefault(s.rolloutId(), Map.of());
            for (var h : new TreeMap<>(health).entrySet()) {
                String who = h.getKey();
                if (s.anomalies().containsKey(who)) {
                    continue;
                }
                GroupHealth g = h.getValue();
                String kind = !g.attached() ? "GROUP_GONE" : g.lag() > policy.lagThreshold() ? "LAG" : null;
                if (kind == null) {
                    continue;
                }
                String detail = kind.equals("LAG") ? "lag " + g.lag() + " > umbral " + policy.lagThreshold()
                        : "el group ya no está vinculado al subject";
                out.addAll(one(events.event(s.rolloutId(), s.subjectName(), RolloutEventType.ROLLOUT_ANOMALY_DETECTED,
                        who, null, now, b -> b.setRolloutAnomalyDetected(RolloutAnomalyDetected.newBuilder()
                                .setParticipant(who).setKind(kind).setLag(kind.equals("LAG") ? g.lag() : null)
                                .setDetail(detail).build()))));
            }
            if (s.anomalies().isEmpty() && s.releasedAt() != null
                    && !now.isBefore(s.releasedAt().plus(policy.monitoringWindow()))) {
                out.addAll(one(events.event(s.rolloutId(), s.subjectName(), RolloutEventType.ROLLOUT_COMPLETED,
                        "monitoring", null, now, b -> b.setRolloutCompleted(RolloutCompleted.newBuilder()
                                .setVersion(s.announcedVersion()).setCompletedBy("monitoring").build()))));
            }
        }
        return out;
    }

    private List<RolloutEvent> one(RolloutEvent e) {
        return projection.applyAll(List.of(e));
    }
}
