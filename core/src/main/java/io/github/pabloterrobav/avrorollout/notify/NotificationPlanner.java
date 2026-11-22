package io.github.pabloterrobav.avrorollout.notify;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.ParticipantStatus;
import platform.schemaecosystem.v1.notifications.RecipientKind;
import platform.schemaecosystem.v1.rolloutevents.AckResult;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

/**
 * Plan de notificaciones de {@code docs/diario/03} §8, como función pura: un evento de rollout (con el estado
 * <em>después</em> de aplicarlo) → a quién hay que avisar y con qué plantilla. Mismo evento, mismas
 * peticiones, mismos {@code notificationId}: relanzar no duplica.
 */
public final class NotificationPlanner {

    /** Destinatario lógico de gobierno/plataforma (docs/diario/03 §2). */
    public static final String GOVERNANCE = "platform-governance";
    /** Hitos de recordatorio, en días antes de D (docs/diario/03 §8). */
    static final int[] REMINDER_DAYS = {7, 3, 1};

    private final String cluster;

    public NotificationPlanner(String cluster) {
        this.cluster = cluster;
    }

    public List<NotificationRequest> plan(RolloutEvent e, RolloutState s) {
        List<NotificationRequest> out = new ArrayList<>();
        String cause = e.getHeader().getEventId();
        long at = e.getHeader().getOccurredAt().toEpochMilli();
        Map<String, String> base = base(s);
        switch (e.getHeader().getEventType()) {
            case ROLLOUT_ANNOUNCED -> {
                for (String who : s.participants().keySet()) {
                    out.add(req(s, who, RecipientKind.PARTICIPANT, "ANNOUNCED", base, cause, at));
                }
            }
            case PARTICIPANT_ADDED -> {
                // Participante nuevo detectado por el lineage con el rollout ya anunciado: mismo aviso, plazo restante
                var pa = e.getParticipantAdded();
                if (pa.getSource().equals("OBSERVED") && (s.status() == RolloutState.Status.AWAITING_CONSUMERS
                        || s.status() == RolloutState.Status.OVERDUE)) {
                    out.add(req(s, pa.getParticipant(), RecipientKind.PARTICIPANT, "ANNOUNCED", base, cause, at));
                }
            }
            case CONSUMER_ACK_EVALUATED -> {
                var a = e.getConsumerAckEvaluated();
                var p = new LinkedHashMap<>(base);
                p.put("participant", a.getParticipant());
                p.put("ackType", a.getAckType().name());
                p.put("result", a.getResult().name());
                p.put("progress", progress(s));
                p.put("pending", String.join(", ", s.pending()).isEmpty() ? "ninguno" : String.join(", ", s.pending()));
                out.add(req(s, s.owner(), RecipientKind.OWNER, "PROGRESS", p, cause, at));
                if (a.getResult() == AckResult.REJECTED) {
                    var r = new LinkedHashMap<>(p);
                    r.put("reasons", String.join("; ", a.getReasons()));
                    out.add(req(s, a.getParticipant(), RecipientKind.PARTICIPANT, "ACK_REJECTED", r, cause, at));
                }
            }
            case ROLLOUT_READY -> {
                var p = new LinkedHashMap<>(base);
                p.put("accepted", String.join(", ", e.getRolloutReady().getAcceptedParticipants()));
                p.put("waived", String.join(", ", e.getRolloutReady().getWaivedParticipants()));
                out.add(req(s, s.owner(), RecipientKind.OWNER, "READY", p, cause, at));
            }
            case ROLLOUT_OVERDUE -> {
                var p = new LinkedHashMap<>(base);
                p.put("pending", String.join(", ", e.getRolloutOverdue().getPending()));
                out.add(req(s, s.owner(), RecipientKind.OWNER, "OVERDUE", p, cause, at));
                out.add(req(s, GOVERNANCE, RecipientKind.GOVERNANCE, "OVERDUE", p, cause, at));
                for (String who : e.getRolloutOverdue().getPending()) {
                    out.add(req(s, who, RecipientKind.PARTICIPANT, "OVERDUE", p, cause, at));
                }
            }
            case ROLLOUT_DEADLINE_EXTENDED -> {
                var p = new LinkedHashMap<>(base);
                p.put("previousReleaseDate", e.getDeadlineExtended().getPreviousReleaseDate().toString());
                p.put("reason", e.getDeadlineExtended().getReason());
                for (String who : s.pending()) {
                    out.add(req(s, who, RecipientKind.PARTICIPANT, "EXTENDED", p, cause, at));
                }
            }
            case ROLLOUT_VIOLATION_DETECTED -> {
                var v = e.getRolloutViolationDetected();
                var p = new LinkedHashMap<>(base);
                p.put("version", String.valueOf(v.getVersion()));
                p.put("firstSeenAt", v.getFirstSeenAt().toString());
                p.put("pending", v.getPending().isEmpty() ? "ninguno" : String.join(", ", v.getPending()));
                out.add(req(s, s.owner(), RecipientKind.OWNER, "VIOLATION", p, cause, at));
                out.add(req(s, GOVERNANCE, RecipientKind.GOVERNANCE, "VIOLATION", p, cause, at));
                for (String who : v.getPending()) {
                    out.add(req(s, who, RecipientKind.PARTICIPANT, "VIOLATION", p, cause, at));
                }
            }
            case ROLLOUT_RELEASED -> s.participants().keySet()
                    .forEach(who -> out.add(req(s, who, RecipientKind.PARTICIPANT, "RELEASED", base, cause, at)));
            case ROLLOUT_ANOMALY_DETECTED -> {
                var a = e.getRolloutAnomalyDetected();
                var p = new LinkedHashMap<>(base);
                p.put("participant", a.getParticipant());
                p.put("kind", a.getKind());
                p.put("detail", a.getDetail());
                out.add(req(s, s.owner(), RecipientKind.OWNER, "ANOMALY", p, cause, at));
                out.add(req(s, a.getParticipant(), RecipientKind.PARTICIPANT, "ANOMALY", p, cause, at));
            }
            case ROLLOUT_ROLLED_BACK -> {
                var p = new LinkedHashMap<>(base);
                p.put("reason", e.getRolloutRolledBack().getReason());
                out.add(req(s, s.owner(), RecipientKind.OWNER, "ROLLED_BACK", p, cause, at));
                out.add(req(s, GOVERNANCE, RecipientKind.GOVERNANCE, "ROLLED_BACK", p, cause, at));
                s.participants().keySet()
                        .forEach(who -> out.add(req(s, who, RecipientKind.PARTICIPANT, "ROLLED_BACK", p, cause, at)));
            }
            case ROLLOUT_COMPLETED -> {
                out.add(req(s, s.owner(), RecipientKind.OWNER, "COMPLETED", base, cause, at));
                s.participants().keySet()
                        .forEach(who -> out.add(req(s, who, RecipientKind.PARTICIPANT, "COMPLETED", base, cause, at)));
            }
            case ROLLOUT_CANCELLED -> {
                var p = new LinkedHashMap<>(base);
                p.put("reason", e.getRolloutCancelled().getReason());
                if (e.getRolloutCancelled().getSoftDeleteVersion() != null) {
                    p.put("softDeleteVersion", String.valueOf(e.getRolloutCancelled().getSoftDeleteVersion()));
                }
                out.add(req(s, s.owner(), RecipientKind.OWNER, "CANCELLED", p, cause, at));
                if (s.announcedVersion() != null) {
                    s.participants().keySet()
                            .forEach(who -> out.add(req(s, who, RecipientKind.PARTICIPANT, "CANCELLED", p, cause, at)));
                }
            }
            default -> { }
        }
        return out;
    }

    /**
     * Recordatorios D-7 / D-3 / D-1 para los participantes que aún no han confirmado. Se emite solo el hito más
     * reciente ya alcanzado (si se ejecuta tarde no se mandan tres de golpe) y una vez por hito y fecha D.
     */
    public List<NotificationRequest> reminders(RolloutState s, Instant now) {
        if (s.status() != RolloutState.Status.AWAITING_CONSUMERS || !now.isBefore(s.releaseDate())) {
            return List.of();
        }
        Duration left = Duration.between(now, s.releaseDate());
        Integer hit = null;
        for (int days : REMINDER_DAYS) { // 7, 3, 1: de mayor a menor; el último alcanzado es el más cercano a D
            if (left.compareTo(Duration.ofDays(days)) <= 0) {
                hit = days;
            }
        }
        if (hit == null) {
            return List.of();
        }
        var p = new LinkedHashMap<>(base(s));
        p.put("threshold", "D-" + hit);
        p.put("daysLeft", String.valueOf(left.toDays() + (left.toHoursPart() > 0 || left.toMinutesPart() > 0 ? 1 : 0)));
        String cause = "reminder/D-" + hit + "/" + s.releaseDate().toEpochMilli();
        List<NotificationRequest> out = new ArrayList<>();
        for (var en : s.participants().entrySet()) {
            if (en.getValue() == ParticipantStatus.PENDING || en.getValue() == ParticipantStatus.REJECTED) {
                out.add(req(s, en.getKey(), RecipientKind.PARTICIPANT, "REMINDER", p, cause, now.toEpochMilli()));
            }
        }
        return out;
    }

    private NotificationRequest req(RolloutState s, String recipient, RecipientKind kind, String template,
                                    Map<String, String> params, String cause, long at) {
        String id = EventIds.v5(cluster + "/notification/" + s.rolloutId() + "/" + cause + "/" + recipient + "/" + template);
        return new NotificationRequest(id, s.rolloutId(), s.subjectName(), recipient, kind, template, Map.copyOf(params),
                cause, at);
    }

    private static Map<String, String> base(RolloutState s) {
        var p = new LinkedHashMap<String, String>();
        p.put("subject", s.subjectName());
        p.put("rolloutId", s.rolloutId());
        p.put("releaseDate", s.releaseDate().toString());
        p.put("version", s.announcedVersion() == null ? "?" : String.valueOf(s.announcedVersion()));
        p.put("reason", s.reason() == null ? "" : s.reason());
        return p;
    }

    private static String progress(RolloutState s) {
        long ok = s.participants().values().stream()
                .filter(v -> v == ParticipantStatus.ACCEPTED || v == ParticipantStatus.WAIVED).count();
        return ok + "/" + s.participants().size();
    }
}
