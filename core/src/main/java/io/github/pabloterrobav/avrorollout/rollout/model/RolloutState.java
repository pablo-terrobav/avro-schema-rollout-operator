package io.github.pabloterrobav.avrorollout.rollout.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * El estado de un rollout, reconstruido desde sus eventos. <b>Solo lectura</b> hacia fuera: lo único que lo cambia es
 * {@link RolloutProjection#apply} (el fold de {@code rolloutevents}).
 */
public final class RolloutState {

    public enum Status { REQUESTED, APPROVED, AWAITING_CONSUMERS, READY, OVERDUE, RELEASED, COMPLETED, CANCELLED, ROLLED_BACK }

    public enum ParticipantStatus { PENDING, REJECTED, ACCEPTED, WAIVED }

    final String rolloutId;
    final String subjectName;
    final Instant requestedAt;
    final String owner;
    Instant releaseDate;
    Status status = Status.REQUESTED;
    String reason;
    Integer announcedVersion;
    String announcedFingerprint;
    Instant violationAt;
    Instant releasedAt;
    final Map<String, String> anomalies = new LinkedHashMap<>();
    final Map<String, ParticipantStatus> participants = new LinkedHashMap<>();
    final Map<String, AckOutcome> acks = new LinkedHashMap<>();

    /** Un ack evaluado: el resultado y los motivos, tal como los publicó el coordinador. */
    public record AckOutcome(String eventId, String participant, String ackType, boolean accepted,
                             List<String> reasons) {
    }

    RolloutState(String rolloutId, String subjectName, Instant requestedAt, Instant releaseDate, String owner) {
        this.rolloutId = rolloutId;
        this.subjectName = subjectName;
        this.requestedAt = requestedAt;
        this.releaseDate = releaseDate;
        this.owner = owner;
    }

    public String rolloutId() {
        return rolloutId;
    }

    public String subjectName() {
        return subjectName;
    }

    public Instant requestedAt() {
        return requestedAt;
    }

    public String owner() {
        return owner;
    }

    /** La fecha D de liberación (cambia con {@code ROLLOUT_DEADLINE_EXTENDED}). */
    public Instant releaseDate() {
        return releaseDate;
    }

    public Status status() {
        return status;
    }

    public String reason() {
        return reason;
    }

    /** La versión anunciada; {@code null} hasta el anuncio. */
    public Integer announcedVersion() {
        return announcedVersion;
    }

    public String announcedFingerprint() {
        return announcedFingerprint;
    }

    /** Cuándo se vio en el wire la versión anunciada antes de READY (violación); {@code null} si no ha ocurrido. */
    public Instant violationAt() {
        return violationAt;
    }

    /** Inicio de la monitorización (momento de la liberación). */
    public Instant releasedAt() {
        return releasedAt;
    }

    /** Participantes con anomalía abierta durante la monitorización: participante → tipo. */
    public Map<String, String> anomalies() {
        return Collections.unmodifiableMap(anomalies);
    }

    /** Participante → estado, en orden de alta. */
    public Map<String, ParticipantStatus> participants() {
        return Collections.unmodifiableMap(participants);
    }

    /** Los acks evaluados, por el {@code eventId} de su evaluación (el operador comprueba así si un ack ya consta). */
    public Map<String, AckOutcome> acks() {
        return Collections.unmodifiableMap(acks);
    }

    public boolean terminal() {
        return status == Status.COMPLETED || status == Status.CANCELLED || status == Status.ROLLED_BACK;
    }

    /** Los participantes que aún bloquean READY (sin ack aceptado ni waiver). */
    public List<String> pending() {
        return participants.entrySet().stream()
                .filter(e -> e.getValue() == ParticipantStatus.PENDING || e.getValue() == ParticipantStatus.REJECTED)
                .map(Map.Entry::getKey).toList();
    }
}
