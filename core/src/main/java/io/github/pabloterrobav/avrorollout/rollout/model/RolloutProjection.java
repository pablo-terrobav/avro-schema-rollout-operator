package io.github.pabloterrobav.avrorollout.rollout.model;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.ParticipantStatus;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.Status;
import platform.schemaecosystem.v1.rolloutevents.AckResult;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

/**
 * El fold de {@code rolloutevents}: el estado de cada rollout. Es una de las dos lecturas de esa familia (la otra es
 * {@link RolloutLedger}, por intervalos de tiempo, para el evaluador). La usan el coordinador y el notificador.
 */
public final class RolloutProjection {

    private final Map<String, RolloutState> rollouts = new LinkedHashMap<>();

    public Optional<RolloutState> find(String rolloutId) {
        return Optional.ofNullable(rollouts.get(rolloutId));
    }

    /** Todos los rollouts, en orden de petición. */
    public List<RolloutState> all() {
        return List.copyOf(rollouts.values());
    }

    /** Aplica varios eventos y los devuelve (para encadenar: "estos son los aceptados, ya aplicados"). */
    public List<RolloutEvent> applyAll(List<RolloutEvent> events) {
        events.forEach(this::apply);
        return events;
    }

    /** Aplica un evento al estado. Es lo único que modifica el estado: valen igual los propios y los releídos. */
    public void apply(RolloutEvent e) {
        var type = e.getHeader().getEventType();
        RolloutState s = rollouts.get(e.getRolloutId());
        switch (type) {
            case ROLLOUT_REQUESTED -> {
                var r = e.getRolloutRequested();
                RolloutState created = new RolloutState(e.getRolloutId(), e.getSubjectName(),
                        e.getHeader().getOccurredAt(), r.getReleaseDate(), r.getOwner());
                created.reason = r.getReason();
                rollouts.put(e.getRolloutId(), created);
            }
            case ROLLOUT_APPROVED -> s.status = Status.APPROVED;
            case PARTICIPANT_ADDED -> s.participants.putIfAbsent(e.getParticipantAdded().getParticipant(),
                    ParticipantStatus.PENDING);
            case ROLLOUT_ANNOUNCED -> {
                s.status = Status.AWAITING_CONSUMERS;
                s.announcedVersion = e.getRolloutAnnounced().getVersion();
                s.announcedFingerprint = e.getRolloutAnnounced().getContentFingerprint();
            }
            case CONSUMER_ACK_EVALUATED -> {
                var a = e.getConsumerAckEvaluated();
                s.participants.put(a.getParticipant(),
                        a.getResult() == AckResult.ACCEPTED ? ParticipantStatus.ACCEPTED : ParticipantStatus.REJECTED);
                s.acks.put(e.getHeader().getEventId(), new RolloutState.AckOutcome(e.getHeader().getEventId(),
                        a.getParticipant(), a.getAckType().name(), a.getResult() == AckResult.ACCEPTED,
                        List.copyOf(a.getReasons())));
            }
            case PARTICIPANT_WAIVED -> s.participants.put(e.getParticipantWaived().getParticipant(),
                    ParticipantStatus.WAIVED);
            case ROLLOUT_READY -> s.status = Status.READY;
            case ROLLOUT_OVERDUE -> s.status = Status.OVERDUE;
            case ROLLOUT_DEADLINE_EXTENDED -> {
                s.releaseDate = e.getDeadlineExtended().getNewReleaseDate();
                if (s.status == Status.OVERDUE) {
                    s.status = Status.AWAITING_CONSUMERS;
                }
            }
            case ROLLOUT_VIOLATION_DETECTED -> s.violationAt = e.getRolloutViolationDetected().getFirstSeenAt();
            case ROLLOUT_RELEASED -> {
                s.status = Status.RELEASED;
                s.releasedAt = e.getHeader().getOccurredAt();
            }
            case ROLLOUT_ANOMALY_DETECTED -> s.anomalies.put(e.getRolloutAnomalyDetected().getParticipant(),
                    e.getRolloutAnomalyDetected().getKind());
            case ROLLOUT_ROLLED_BACK -> s.status = Status.ROLLED_BACK;
            case ROLLOUT_COMPLETED -> s.status = Status.COMPLETED;
            case ROLLOUT_CANCELLED -> s.status = Status.CANCELLED;
            default -> { }
        }
    }
}
