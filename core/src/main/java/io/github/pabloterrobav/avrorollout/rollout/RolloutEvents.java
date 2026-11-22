package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Instant;
import java.util.function.Consumer;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import platform.schemaecosystem.v1.rolloutevents.EventHeader;
import platform.schemaecosystem.v1.rolloutevents.EventSource;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;
import platform.schemaecosystem.v1.rolloutevents.SubjectRef;

/**
 * Construcción de los eventos de rollout: cabecera, {@code SubjectRef} y {@code eventId} determinista. El id depende
 * solo del cluster, el rollout, el tipo y un discriminador: si cambiara, un coordinador relanzado duplicaría.
 */
public final class RolloutEvents {

    private final String cluster;
    private final String version;

    public RolloutEvents(String cluster, String componentVersion) {
        this.cluster = cluster;
        this.version = componentVersion;
    }

    public static String rolloutId(String cluster, String subjectName, Instant requestedAt) {
        return rolloutId(cluster, subjectName, String.valueOf(requestedAt.toEpochMilli()));
    }

    /**
     * @param stamp lo que distingue esta petición de otras del mismo subject: los milisegundos de la orden (línea de
     *              comandos) o una clave de idempotencia (el operador: el {@code creationTimestamp} del recurso)
     */
    public static String rolloutId(String cluster, String subjectName, String stamp) {
        return EventIds.v5(cluster + "/rollout-id/" + subjectName + "/" + stamp);
    }

    /** El {@code eventId} de un evento de rollout: lo usa quien necesita saber si una orden ya consta (el operador). */
    public static String eventId(String cluster, String rolloutId, RolloutEventType type, String disc) {
        return EventIds.v5(cluster + "/rollout/" + rolloutId + "/" + type + "/" + disc);
    }

    String cluster() {
        return cluster;
    }

    /**
     * @param disc      discriminador del {@code eventId} dentro del rollout y el tipo (vacío si solo hay uno)
     * @param causation {@code eventId} que lo causó, o {@code null}
     * @param slot      rellena la ranura del tipo
     */
    RolloutEvent event(String rolloutId, String subjectName, RolloutEventType type, String disc, String causation,
                       Instant now, Consumer<RolloutEvent.Builder> slot) {
        String id = eventId(cluster, rolloutId, type, disc);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(type).setOccurredAt(now).setObservedAt(now)
                .setSource(EventSource.newBuilder().setComponent("avro-coordinator").setInstance(cluster)
                        .setVersion(version).build())
                .setSourcePosition(null).setCorrelationId(rolloutId).setCausationId(causation).build();
        var ref = SubjectRefs.of(cluster, subjectName);
        var b = RolloutEvent.newBuilder().setHeader(header).setRolloutId(rolloutId).setSubjectName(subjectName)
                .setSubjectRef(SubjectRef.newBuilder()
                        .setCluster(ref.getCluster()).setDomain(ref.getDomain()).setSubject(ref.getSubject())
                        .setMajorVersion(ref.getMajorVersion()).build());
        slot.accept(b);
        return b.build();
    }
}
