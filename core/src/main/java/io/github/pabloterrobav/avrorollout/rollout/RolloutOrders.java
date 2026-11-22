package io.github.pabloterrobav.avrorollout.rollout;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.ParticipantStatus;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.Status;
import platform.schemaecosystem.v1.rolloutevents.AckResult;
import platform.schemaecosystem.v1.rolloutevents.AckType;
import platform.schemaecosystem.v1.rolloutevents.ConsumerAckEvaluated;
import platform.schemaecosystem.v1.rolloutevents.ConsumerAckSubmitted;
import platform.schemaecosystem.v1.rolloutevents.DeadlineExtended;
import platform.schemaecosystem.v1.rolloutevents.ParticipantAdded;
import platform.schemaecosystem.v1.rolloutevents.ParticipantWaived;
import platform.schemaecosystem.v1.rolloutevents.RolloutApproved;
import platform.schemaecosystem.v1.rolloutevents.RolloutCancelled;
import platform.schemaecosystem.v1.rolloutevents.RolloutCompleted;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;
import platform.schemaecosystem.v1.rolloutevents.RolloutReady;
import platform.schemaecosystem.v1.rolloutevents.RolloutReleased;
import platform.schemaecosystem.v1.rolloutevents.RolloutRequested;
import platform.schemaecosystem.v1.rolloutevents.RolloutRolledBack;

/**
 * Las órdenes de personas (docs/diario/04: Kafka no transporta órdenes, solo eventos aceptados). Cada una se valida contra el
 * estado: si vale, devuelve los eventos aceptados (ya aplicados a la proyección); si no, lanza
 * {@link RolloutRejectedException} y no cambia nada.
 */
public final class RolloutOrders {

    private final RolloutProjection projection;
    private final RolloutEvents events;
    private final RolloutPolicy policy;

    public RolloutOrders(RolloutProjection projection, RolloutEvents events, RolloutPolicy policy) {
        this.projection = projection;
        this.events = events;
        this.policy = policy;
    }

    /**
     * Una orden tipada: la valida y devuelve los eventos aceptados (o lanza {@link RolloutRejectedException}).
     *
     * @param writers para un ack {@code VERIFIED}: las versiones del subject contra las que se comprueba el lector
     */
    public List<RolloutEvent> handle(RolloutOrder order, Function<RolloutState, List<Existing>> writers, Instant now) {
        return handle(order, writers, now, null);
    }

    /**
     * Igual, con una <b>clave de idempotencia</b> (docs/diario/08 §4.6): sustituye a la hora de la orden en el
     * {@code rolloutId} (petición) y en el discriminador de los eventos que pueden repetirse (ack, waiver, ampliación).
     * La misma orden con la misma clave da los mismos {@code eventId}, y {@code EventPublisher} no la duplica. Sin clave
     * ({@code null}), los milisegundos de {@code now}, como siempre.
     */
    public List<RolloutEvent> handle(RolloutOrder order, Function<RolloutState, List<Existing>> writers, Instant now,
                                     String key) {
        String stamp = key != null ? key : String.valueOf(now.toEpochMilli());
        return switch (order) {
            case RolloutOrder.Request r -> request(r.subjectName(), r.releaseDate(), r.owner(), r.reason(),
                    r.participants(), r.observed(), r.contacts(), r.by(), now, stamp);
            case RolloutOrder.Approve o -> approve(o.rolloutId(), o.by(), now);
            case RolloutOrder.Ack o -> submitAck(o.rolloutId(), o.participant(), o.type(), o.readerSchemaText(),
                    o.justification(), o.by(),
                    o.type() == AckType.VERIFIED ? writers.apply(state(o.rolloutId())) : List.of(), now, stamp);
            case RolloutOrder.Waive o -> waive(o.rolloutId(), o.participant(), o.by(), o.justification(), now, stamp);
            case RolloutOrder.Extend o -> extend(o.rolloutId(), o.newReleaseDate(), o.by(), o.reason(), now, stamp);
            case RolloutOrder.Released o -> reportReleased(o.rolloutId(), o.by(), now);
            case RolloutOrder.Rollback o -> rollback(o.rolloutId(), o.by(), o.reason(), now);
            case RolloutOrder.Complete o -> complete(o.rolloutId(), o.by(), now);
            case RolloutOrder.Cancel o -> cancel(o.rolloutId(), o.by(), o.reason(), now);
        };
    }

    /**
     * @param participants declarados por el productor ({@code DECLARED_IN_REQUEST})
     * @param observed     calculados con el lineage ({@code OBSERVED}); los que ya estén declarados no se repiten
     */
    public List<RolloutEvent> request(String subjectName, Instant releaseDate, String owner, String reason,
                                      List<String> participants, List<String> observed, List<String> contacts,
                                      String requestedBy, Instant now) {
        return request(subjectName, releaseDate, owner, reason, participants, observed, contacts, requestedBy, now,
                String.valueOf(now.toEpochMilli()));
    }

    private List<RolloutEvent> request(String subjectName, Instant releaseDate, String owner, String reason,
                                       List<String> participants, List<String> observed, List<String> contacts,
                                       String requestedBy, Instant now, String stamp) {
        if (participants.isEmpty() && observed.isEmpty()) {
            throw new RolloutRejectedException("no hay participantes: decláralos o usa el lineage (auto=true) y que haya "
                    + "consumer groups enlazados al subject");
        }
        if (reason == null || reason.isBlank()) {
            throw new RolloutRejectedException("falta el motivo del cambio");
        }
        long notice = businessDaysBetween(now, releaseDate);
        if (notice < policy.minNoticeBusinessDays()) {
            throw new RolloutRejectedException("preaviso insuficiente: %d días laborables y la política exige %d"
                    .formatted(notice, policy.minNoticeBusinessDays()));
        }
        for (RolloutState s : projection.all()) {
            if (!s.terminal() && s.subjectName().equals(subjectName)) {
                throw new RolloutRejectedException("ya hay un rollout activo para " + subjectName + ": " + s.rolloutId());
            }
        }
        String id = RolloutEvents.rolloutId(events.cluster(), subjectName, stamp);
        List<RolloutEvent> out = new ArrayList<>();
        out.add(events.event(id, subjectName, RolloutEventType.ROLLOUT_REQUESTED, "", null, now,
                b -> b.setRolloutRequested(RolloutRequested.newBuilder().setReleaseDate(releaseDate).setOwner(owner)
                        .setReason(reason).setParticipants(participants).setContacts(contacts)
                        .setRequestedBy(requestedBy).build())));
        for (String p : participants) {
            out.add(events.event(id, subjectName, RolloutEventType.PARTICIPANT_ADDED, p, null, now,
                    b -> b.setParticipantAdded(ParticipantAdded.newBuilder().setParticipant(p)
                            .setSource("DECLARED_IN_REQUEST").build())));
        }
        for (String p : observed) {
            if (!participants.contains(p)) {
                out.add(events.event(id, subjectName, RolloutEventType.PARTICIPANT_ADDED, p, null, now,
                        b -> b.setParticipantAdded(ParticipantAdded.newBuilder().setParticipant(p)
                                .setSource("OBSERVED").build())));
            }
        }
        if (!policy.requiresApproval()) {
            out.add(events.event(id, subjectName, RolloutEventType.ROLLOUT_APPROVED, "", null, now,
                    b -> b.setRolloutApproved(RolloutApproved.newBuilder().setApprovedBy("policy:auto").build())));
        }
        return projection.applyAll(out);
    }

    public List<RolloutEvent> approve(String rolloutId, String approvedBy, Instant now) {
        RolloutState s = state(rolloutId);
        require(s.status() == Status.REQUESTED, s, "solo se aprueba un rollout en REQUESTED");
        return one(events.event(rolloutId, s.subjectName(), RolloutEventType.ROLLOUT_APPROVED, "", null, now,
                b -> b.setRolloutApproved(RolloutApproved.newBuilder().setApprovedBy(approvedBy).build())));
    }

    /** @param writers versiones contra las que se comprueba un ack {@code VERIFIED} (las elige quien llama) */
    public List<RolloutEvent> submitAck(String rolloutId, String participant, AckType type, String readerSchemaText,
                                        String justification, String submittedBy, List<Existing> writers, Instant now) {
        return submitAck(rolloutId, participant, type, readerSchemaText, justification, submittedBy, writers, now,
                String.valueOf(now.toEpochMilli()));
    }

    private List<RolloutEvent> submitAck(String rolloutId, String participant, AckType type, String readerSchemaText,
                                         String justification, String submittedBy, List<Existing> writers, Instant now,
                                         String stamp) {
        RolloutState s = state(rolloutId);
        require(s.status() == Status.AWAITING_CONSUMERS || s.status() == Status.OVERDUE, s,
                "solo se aceptan acks con el rollout anunciado y sin cerrar");
        if (!s.participants().containsKey(participant)) {
            throw new RolloutRejectedException("'%s' no es participante de %s (participantes: %s)"
                    .formatted(participant, rolloutId, s.participants().keySet()));
        }
        AckVerifier.Verdict verdict = AckVerifier.verify(type, readerSchemaText, justification, writers);
        String disc = participant + "/" + stamp;
        List<RolloutEvent> out = new ArrayList<>();
        RolloutEvent submitted = events.event(rolloutId, s.subjectName(), RolloutEventType.CONSUMER_ACK_SUBMITTED, disc,
                null, now, b -> b.setConsumerAckSubmitted(ConsumerAckSubmitted.newBuilder().setParticipant(participant)
                        .setAckType(type).setReaderSchemaText(readerSchemaText)
                        .setReaderContentFingerprint(verdict.readerContentFingerprint())
                        .setJustification(justification).setSubmittedBy(submittedBy).build()));
        out.add(submitted);
        AckResult result = verdict.accepted() ? AckResult.ACCEPTED : AckResult.REJECTED;
        out.add(events.event(rolloutId, s.subjectName(), RolloutEventType.CONSUMER_ACK_EVALUATED, disc,
                submitted.getHeader().getEventId(), now,
                b -> b.setConsumerAckEvaluated(ConsumerAckEvaluated.newBuilder().setParticipant(participant)
                        .setAckType(type).setResult(result).setReasons(verdict.reasons()).build())));
        List<RolloutEvent> all = new ArrayList<>(projection.applyAll(out));
        all.addAll(readyIfComplete(s, now));
        return all;
    }

    public List<RolloutEvent> waive(String rolloutId, String participant, String waivedBy, String justification,
                                    Instant now) {
        return waive(rolloutId, participant, waivedBy, justification, now, String.valueOf(now.toEpochMilli()));
    }

    private List<RolloutEvent> waive(String rolloutId, String participant, String waivedBy, String justification,
                                     Instant now, String stamp) {
        RolloutState s = state(rolloutId);
        require(s.status() == Status.AWAITING_CONSUMERS || s.status() == Status.OVERDUE, s,
                "solo se dispensa con el rollout anunciado y sin cerrar");
        if (!s.participants().containsKey(participant)) {
            throw new RolloutRejectedException("'%s' no es participante de %s".formatted(participant, rolloutId));
        }
        if (justification == null || justification.isBlank()) {
            throw new RolloutRejectedException("un waiver exige justificación: es una decisión explícita y registrada");
        }
        List<RolloutEvent> out = new ArrayList<>(one(events.event(rolloutId, s.subjectName(),
                RolloutEventType.PARTICIPANT_WAIVED, participant + "/" + stamp, null, now,
                b -> b.setParticipantWaived(ParticipantWaived.newBuilder().setParticipant(participant)
                        .setWaivedBy(waivedBy).setJustification(justification).build()))));
        out.addAll(readyIfComplete(s, now));
        return out;
    }

    public List<RolloutEvent> extend(String rolloutId, Instant newReleaseDate, String extendedBy, String reason,
                                     Instant now) {
        return extend(rolloutId, newReleaseDate, extendedBy, reason, now, String.valueOf(now.toEpochMilli()));
    }

    private List<RolloutEvent> extend(String rolloutId, Instant newReleaseDate, String extendedBy, String reason,
                                      Instant now, String stamp) {
        RolloutState s = state(rolloutId);
        require(s.status() == Status.AWAITING_CONSUMERS || s.status() == Status.OVERDUE || s.status() == Status.APPROVED,
                s, "solo se amplía el plazo antes de READY");
        if (!newReleaseDate.isAfter(s.releaseDate())) {
            throw new RolloutRejectedException("la nueva fecha debe ser posterior a la actual (" + s.releaseDate() + ")");
        }
        Instant previous = s.releaseDate();
        return one(events.event(rolloutId, s.subjectName(), RolloutEventType.ROLLOUT_DEADLINE_EXTENDED,
                stamp, null, now,
                b -> b.setDeadlineExtended(DeadlineExtended.newBuilder().setPreviousReleaseDate(previous)
                        .setNewReleaseDate(newReleaseDate).setExtendedBy(extendedBy).setReason(reason).build())));
    }

    /** El productor comunica que ha liberado (si no lo detecta antes el sampler del wire). Solo en READY (docs/diario/03 §7). */
    public List<RolloutEvent> reportReleased(String rolloutId, String reportedBy, Instant now) {
        RolloutState s = state(rolloutId);
        require(s.status() == Status.READY, s, "el productor solo libera en READY");
        return one(events.event(rolloutId, s.subjectName(), RolloutEventType.ROLLOUT_RELEASED, "", null, now,
                b -> b.setRolloutReleased(RolloutReleased.newBuilder().setReportedBy(reportedBy)
                        .setVersion(s.announcedVersion()).build())));
    }

    /** El productor vuelve a la versión anterior tras liberar. Solo en RELEASED (fase de monitorización). */
    public List<RolloutEvent> rollback(String rolloutId, String rolledBackBy, String reason, Instant now) {
        RolloutState s = state(rolloutId);
        require(s.status() == Status.RELEASED, s, "solo se revierte un rollout liberado y aún sin completar");
        require(reason != null && !reason.isBlank(), s, "el rollback exige un motivo");
        return one(events.event(rolloutId, s.subjectName(), RolloutEventType.ROLLOUT_ROLLED_BACK, "", null, now,
                b -> b.setRolloutRolledBack(RolloutRolledBack.newBuilder()
                        .setVersion(s.announcedVersion()).setRolledBackBy(rolledBackBy).setReason(reason).build())));
    }

    public List<RolloutEvent> complete(String rolloutId, String completedBy, Instant now) {
        RolloutState s = state(rolloutId);
        require(s.status() == Status.RELEASED, s, "solo se completa un rollout liberado");
        return one(events.event(rolloutId, s.subjectName(), RolloutEventType.ROLLOUT_COMPLETED, "", null, now,
                b -> b.setRolloutCompleted(RolloutCompleted.newBuilder().setVersion(s.announcedVersion())
                        .setCompletedBy(completedBy).build())));
    }

    public List<RolloutEvent> cancel(String rolloutId, String cancelledBy, String reason, Instant now) {
        RolloutState s = state(rolloutId);
        require(!s.terminal(), s, "el rollout ya está cerrado");
        require(s.status() != Status.RELEASED, s, "tras liberar no se cancela: se completa o se revierte");
        Integer soft = s.announcedVersion();
        return one(events.event(rolloutId, s.subjectName(), RolloutEventType.ROLLOUT_CANCELLED, "", null, now,
                b -> b.setRolloutCancelled(RolloutCancelled.newBuilder().setCancelledBy(cancelledBy).setReason(reason)
                        .setSoftDeleteVersion(soft).build())));
    }

    /** El estado de un rollout, o el rechazo si no existe. */
    public RolloutState state(String rolloutId) {
        return projection.find(rolloutId).orElseThrow(() -> new RolloutRejectedException("rollout desconocido: " + rolloutId));
    }

    static long businessDaysBetween(Instant from, Instant to) {
        LocalDate a = from.atZone(ZoneOffset.UTC).toLocalDate();
        LocalDate b = to.atZone(ZoneOffset.UTC).toLocalDate();
        long n = 0;
        for (LocalDate d = a; d.isBefore(b); d = d.plusDays(1)) {
            if (d.getDayOfWeek() != DayOfWeek.SATURDAY && d.getDayOfWeek() != DayOfWeek.SUNDAY) {
                n++;
            }
        }
        return n;
    }

    private List<RolloutEvent> readyIfComplete(RolloutState s, Instant now) {
        if (s.status() != Status.AWAITING_CONSUMERS && s.status() != Status.OVERDUE) {
            return List.of();
        }
        boolean allTerminal = !s.participants().isEmpty() && s.participants().values().stream()
                .allMatch(p -> p == ParticipantStatus.ACCEPTED || p == ParticipantStatus.WAIVED);
        if (!allTerminal) {
            return List.of();
        }
        List<String> accepted = s.participants().entrySet().stream()
                .filter(e -> e.getValue() == ParticipantStatus.ACCEPTED).map(Map.Entry::getKey).toList();
        List<String> waived = s.participants().entrySet().stream()
                .filter(e -> e.getValue() == ParticipantStatus.WAIVED).map(Map.Entry::getKey).toList();
        return one(events.event(s.rolloutId(), s.subjectName(), RolloutEventType.ROLLOUT_READY, "", null, now,
                b -> b.setRolloutReady(RolloutReady.newBuilder().setAcceptedParticipants(accepted)
                        .setWaivedParticipants(waived).build())));
    }

    private List<RolloutEvent> one(RolloutEvent e) {
        return projection.applyAll(List.of(e));
    }

    private static void require(boolean ok, RolloutState s, String message) {
        if (!ok) {
            throw new RolloutRejectedException("%s (rollout %s en %s)".formatted(message, s.rolloutId(), s.status()));
        }
    }
}
