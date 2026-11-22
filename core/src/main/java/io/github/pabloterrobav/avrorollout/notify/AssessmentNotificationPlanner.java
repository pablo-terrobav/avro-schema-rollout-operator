package io.github.pabloterrobav.avrorollout.notify;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.assessments.Severity;
import platform.schemaecosystem.v1.notifications.RecipientKind;

/**
 * A quién se avisa de un juicio que no pasa por un rollout (política por defecto, a revisar con gobierno, docs/diario/03 §10):
 *
 * <ul>
 *   <li>{@code CRITICAL}: owner del dominio + gobierno.</li>
 *   <li>{@code WARNING}: owner del dominio.</li>
 *   <li>{@code INFO}: nadie (queda en el topic de evaluaciones, a la vista).</li>
 *   <li>Además, los consumidores afectados cuando el propio juicio los conoce ({@code details.groups}), en WARNING y CRITICAL.</li>
 *   <li>Sin dominio (juicio global, p. ej. compatibilidad global): solo gobierno.</li>
 * </ul>
 *
 * <p>Sin catálogo (fase 1), el owner del dominio es una dirección lógica {@code owner-<dominio>} que el canal real
 * resolvería. Solo se avisa de juicios del ruleset vigente y de los de menos de {@code maxAge}: el histórico antiguo
 * no se notifica de golpe. Función pura; ids deterministas (idempotente).
 */
public final class AssessmentNotificationPlanner {

    public static final String TEMPLATE = "ASSESSMENT";

    public static final String DIGEST_TEMPLATE = "ASSESSMENT_DIGEST";

    private final String cluster;
    private final Duration maxAge;
    private final Duration window;

    public AssessmentNotificationPlanner(String cluster, Duration maxAge, Duration window) {
        this.cluster = cluster;
        this.maxAge = maxAge;
        this.window = window;
    }

    /**
     * Lo CRITICAL sale ya y suelto (urgente y poco frecuente). El resto se agrupa en un resumen por
     * {@code subject × destinatario × ventana}, que sale cuando la ventana se cierra: así el contenido es completo y el
     * id (subject, destinatario, inicio de ventana) idempotente aunque el notificador se ejecute muchas veces.
     */
    public List<NotificationRequest> plan(List<SchemaAssessment> assessments, Instant now) {
        List<NotificationRequest> out = new ArrayList<>();
        record Key(String subject, String recipient, RecipientKind kind, long bucket) {
        }
        Map<Key, List<SchemaAssessment>> groups = new java.util.TreeMap<>(java.util.Comparator
                .comparing(Key::subject).thenComparing(Key::recipient).thenComparingLong(Key::bucket));
        for (SchemaAssessment a : assessments) {
            var v = a.getPolicyViolation();
            if (!eligible(a, now)) {
                continue;
            }
            if (v.getSeverity() == Severity.CRITICAL) {
                out.addAll(plan(a, now));
                continue;
            }
            long bucket = Math.floorDiv(a.getHeader().getObservedAt().toEpochMilli(), window.toMillis());
            for (var r : audience(a).entrySet()) {
                groups.computeIfAbsent(new Key(subjectOf(a), r.getKey(), r.getValue(), bucket), k -> new ArrayList<>()).add(a);
            }
        }
        groups.forEach((k, items) -> {
            Instant closes = Instant.ofEpochMilli((k.bucket() + 1) * window.toMillis());
            if (now.isBefore(closes)) {
                return; // ventana abierta: aún pueden llegar más juicios
            }
            items.sort(java.util.Comparator.comparingLong((SchemaAssessment x) -> x.getHeader().getObservedAt().toEpochMilli())
                    .thenComparing(x -> x.getHeader().getEventId()));
            Map<String, String> params = new TreeMap<>();
            params.put("subject", k.subject());
            params.put("count", String.valueOf(items.size()));
            for (int i = 0; i < items.size(); i++) {
                var v = items.get(i).getPolicyViolation();
                String p = "item.%03d.".formatted(i);
                params.put(p + "rule", v.getRuleId());
                params.put(p + "severity", v.getSeverity().name());
                params.put(p + "message", v.getMessage());
                params.put(p + "assessmentId", items.get(i).getHeader().getEventId());
                v.getDetails().forEach((d, val) -> params.put(p + "detail." + d, val));
            }
            String id = EventIds.v5(cluster + "/notification/assessment-digest/" + k.subject() + "/" + k.recipient() + "/"
                    + k.bucket());
            long at = items.get(items.size() - 1).getHeader().getObservedAt().toEpochMilli();
            out.add(new NotificationRequest(id, "assessment/" + k.subject(), k.subject(), k.recipient(), k.kind(),
                    DIGEST_TEMPLATE, Map.copyOf(params), "digest/" + k.bucket(), at));
        });
        return out;
    }

    private boolean eligible(SchemaAssessment a, Instant now) {
        if (a.getPolicyViolation() == null || !io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS.equals(a.getRulesetVersion())) {
            return false;
        }
        var sev = a.getPolicyViolation().getSeverity();
        return sev != Severity.INFO && sev != Severity.UNKNOWN
                && Duration.between(a.getHeader().getObservedAt(), now).compareTo(maxAge) <= 0;
    }

    private static String subjectOf(SchemaAssessment a) {
        return a.getSubjectName() == null ? "(global)" : a.getSubjectName();
    }

    /** destinatario → tipo, según la política de severidad. */
    private static Map<String, RecipientKind> audience(SchemaAssessment a) {
        var v = a.getPolicyViolation();
        String domain = a.getSubjectRef().getDomain();
        Map<String, RecipientKind> to = new LinkedHashMap<>();
        if (domain != null) {
            to.put("owner-" + domain, RecipientKind.OWNER);
        }
        if (v.getSeverity() == Severity.CRITICAL || domain == null) {
            to.putIfAbsent(NotificationPlanner.GOVERNANCE, RecipientKind.GOVERNANCE);
        }
        String groups = v.getDetails().get("groups");
        if (groups != null && !groups.isBlank()) {
            for (String g : groups.split(",")) {
                to.putIfAbsent(g.trim(), RecipientKind.PARTICIPANT);
            }
        }
        return to;
    }

    /** Aviso individual e inmediato de un juicio (lo que se usa para CRITICAL). */
    List<NotificationRequest> plan(SchemaAssessment a, Instant now) {
        if (!eligible(a, now)) {
            return List.of();
        }
        var v = a.getPolicyViolation();
        String subject = subjectOf(a);
        Map<String, String> params = new TreeMap<>();
        params.put("subject", subject);
        params.put("rule", v.getRuleId());
        params.put("severity", v.getSeverity().name());
        params.put("message", v.getMessage());
        params.put("version", v.getVersion() == null ? "" : String.valueOf(v.getVersion()));
        params.put("assessmentId", a.getHeader().getEventId());
        v.getDetails().forEach((k, val) -> params.put("detail." + k, val));
        String cause = a.getHeader().getEventId();
        List<NotificationRequest> out = new ArrayList<>();
        audience(a).forEach((recipient, kind) -> out.add(new NotificationRequest(
                EventIds.v5(cluster + "/notification/assessment/" + cause + "/" + recipient), "assessment/" + subject,
                subject, recipient, kind, TEMPLATE, Map.copyOf(params), cause, a.getHeader().getObservedAt().toEpochMilli())));
        return out;
    }
}
