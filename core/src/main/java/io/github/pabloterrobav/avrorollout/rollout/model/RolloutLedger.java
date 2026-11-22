package io.github.pabloterrobav.avrorollout.rollout.model;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;

/**
 * Intervalos en los que cada subject tuvo un rollout aprobado: desde {@code ROLLOUT_APPROVED} hasta
 * {@code ROLLOUT_COMPLETED} o {@code ROLLOUT_CANCELLED}. Se consulta por <b>instante del hecho</b>, no por
 * orden de llegada: evaluar el mismo historial da siempre el mismo resultado aunque los eventos lleguen en otro orden.
 */
public final class RolloutLedger implements RolloutCoverage {

    private static final class Interval {
        final String rolloutId;
        final Instant from;
        Instant to; // null = abierto
        Instant readyAt; // null = aún no llegó a READY
        Integer version; // versión anunciada
        boolean completed; // cerrado por COMPLETED (la versión pasó a ser el suelo)

        Interval(String rolloutId, Instant from) {
            this.rolloutId = rolloutId;
            this.from = from;
        }
    }

    private final Map<String, List<Interval>> bySubject = new HashMap<>();
    private final Map<String, Instant> closedBeforeApproval = new HashMap<>();

    public void apply(RolloutEvent e) {
        String subject = e.getSubjectName();
        switch (e.getHeader().getEventType()) {
            case ROLLOUT_APPROVED -> {
                var iv = new Interval(e.getRolloutId(), e.getHeader().getOccurredAt());
                Instant early = closedBeforeApproval.remove(e.getRolloutId());
                if (early != null) {
                    iv.to = early;
                }
                bySubject.computeIfAbsent(subject, s -> new ArrayList<>()).add(iv);
            }
            case ROLLOUT_ANNOUNCED -> {
                for (Interval iv : bySubject.getOrDefault(subject, List.of())) {
                    if (iv.rolloutId.equals(e.getRolloutId())) {
                        iv.version = e.getRolloutAnnounced().getVersion();
                    }
                }
            }
            case ROLLOUT_READY -> {
                for (Interval iv : bySubject.getOrDefault(subject, List.of())) {
                    if (iv.rolloutId.equals(e.getRolloutId()) && iv.readyAt == null) {
                        iv.readyAt = e.getHeader().getOccurredAt();
                    }
                }
            }
            case ROLLOUT_COMPLETED, ROLLOUT_CANCELLED, ROLLOUT_ROLLED_BACK -> {
                boolean found = false;
                for (Interval iv : bySubject.getOrDefault(subject, List.of())) {
                    if (iv.rolloutId.equals(e.getRolloutId())) {
                        iv.to = e.getHeader().getOccurredAt();
                        iv.completed = e.getHeader().getEventType() == RolloutEventType.ROLLOUT_COMPLETED;
                        found = true;
                    }
                }
                if (!found) {
                    closedBeforeApproval.put(e.getRolloutId(), e.getHeader().getOccurredAt());
                }
            }
            default -> { }
        }
    }

    @Override
    public Optional<String> activeRollout(String subjectName, Instant at) {
        for (Interval iv : bySubject.getOrDefault(subjectName, List.of())) {
            if (!at.isBefore(iv.from) && (iv.to == null || at.isBefore(iv.to))) {
                return Optional.of(iv.rolloutId);
            }
        }
        return Optional.empty();
    }

    @Override
    public Optional<String> readyRollout(String subjectName, int version, Instant at) {
        for (Interval iv : bySubject.getOrDefault(subjectName, List.of())) {
            if (iv.version != null && iv.version == version && iv.readyAt != null && !at.isBefore(iv.readyAt)
                    && (iv.to == null || at.isBefore(iv.to) || iv.completed)) {
                return Optional.of(iv.rolloutId);
            }
        }
        return Optional.empty();
    }
}
