package io.github.pabloterrobav.avrorollout.notify;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.EventHeader;
import platform.schemaecosystem.v1.assessments.EventSource;
import platform.schemaecosystem.v1.assessments.PolicyViolation;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.assessments.Severity;
import platform.schemaecosystem.v1.assessments.SubjectRef;
import platform.schemaecosystem.v1.notifications.RecipientKind;

class AssessmentNotificationPlannerTest {

    private static final Instant NOW = Instant.parse("2026-11-12T12:00:00Z");
    private static final AssessmentNotificationPlanner PLANNER =
            new AssessmentNotificationPlanner("bss", Duration.ofHours(24), Duration.ofMinutes(10));

    private static SchemaAssessment assessment(String rule, Severity sev, String domain, Map<String, String> details,
                                               Instant observedAt, String ruleset) {
        var header = EventHeader.newBuilder().setEventId("e-" + rule).setEventType(AssessmentType.POLICY_VIOLATION_DETECTED)
                .setOccurredAt(observedAt).setObservedAt(observedAt)
                .setSource(EventSource.newBuilder().setComponent("t").setInstance("bss").setVersion("t").build())
                .setSourcePosition(null).setCorrelationId(null).setCausationId(null).build();
        var ref = SubjectRef.newBuilder().setCluster("bss").setDomain(domain).setSubject("quote").setMajorVersion("v1").build();
        return SchemaAssessment.newBuilder().setHeader(header).setSubjectRef(ref)
                .setSubjectName(domain == null ? null : "bss." + domain + ".quote.v1-value").setBasedOn(List.of())
                .setRulesetVersion(ruleset)
                .setPolicyViolation(PolicyViolation.newBuilder().setRuleId(rule).setSeverity(sev).setMessage("msg " + rule)
                        .setVersion(2).setDetails(details).build()).build();
    }

    private static List<String> to(List<NotificationRequest> rs) {
        return rs.stream().map(NotificationRequest::recipient).toList();
    }

    @Test
    void criticalAvisaAlOwnerDelDominioYAGobiernoYALosConsumidoresAfectados() {
        var a = assessment("PREMATURE_SCHEMA_USE", Severity.CRITICAL, "sales", Map.of("groups", "crm-sync,billing-app"),
                NOW.minusSeconds(60), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        var rs = PLANNER.plan(a, NOW);
        assertEquals(List.of("owner-sales", "platform-governance", "crm-sync", "billing-app"), to(rs));
        assertEquals(List.of(RecipientKind.OWNER, RecipientKind.GOVERNANCE, RecipientKind.PARTICIPANT, RecipientKind.PARTICIPANT),
                rs.stream().map(NotificationRequest::kind).toList());
        assertEquals("assessment/bss.sales.quote.v1-value", rs.get(0).rolloutId());
    }

    @Test
    void warningSoloAvisaAlOwnerYALosConsumidoresInfoANadie() {
        Instant later = NOW.plus(Duration.ofMinutes(30)); // ventana cerrada
        var ev = assessment("TENANT_ADDED_DURING_ROLLOUT", Severity.WARNING, "sales", Map.of(), later.minusSeconds(1500), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        assertEquals(List.of("owner-sales"), to(PLANNER.plan(List.of(ev), later)));
        var del = assessment("TOPIC_DELETED_WITH_CONSUMERS", Severity.WARNING, "sales", Map.of("groups", "crm-sync"), later.minusSeconds(1500), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        assertEquals(List.of("crm-sync", "owner-sales"), to(PLANNER.plan(List.of(del), later)), "un resumen por destinatario, en orden estable");
        assertTrue(PLANNER.plan(List.of(assessment("UNBOUNDED_RETENTION", Severity.INFO, "sales", Map.of(), later.minusSeconds(1500), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS)), later).isEmpty());
    }

    @Test
    void sinDominioSoloGobierno() {
        var a = assessment("COMPAT_DRIFT", Severity.WARNING, null, Map.of(), NOW.minus(Duration.ofMinutes(25)), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        assertEquals(List.of("platform-governance"), to(PLANNER.plan(List.of(a), NOW.plus(Duration.ofMinutes(30)))));
    }

    @Test
    void elHistoricoAntiguoYOtroRulesetNoSeNotifican() {
        assertTrue(PLANNER.plan(assessment("BREAKING_CHANGE", Severity.CRITICAL, "sales", Map.of(), NOW.minus(Duration.ofDays(3)), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS), NOW).isEmpty());
        assertTrue(PLANNER.plan(assessment("BREAKING_CHANGE", Severity.CRITICAL, "sales", Map.of(), NOW.minusSeconds(5), "1"), NOW).isEmpty());
    }

    @Test
    void idsDeterministasYPlantillaConQueHacerYDetalles() {
        var a = assessment("PREMATURE_SCHEMA_USE", Severity.CRITICAL, "sales", Map.of("tenant", "nimbus", "groups", "crm-sync"),
                NOW.minusSeconds(60), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        var x = PLANNER.plan(a, NOW);
        var y = PLANNER.plan(a, NOW.plusSeconds(30));
        assertEquals(x.stream().map(NotificationRequest::notificationId).toList(), y.stream().map(NotificationRequest::notificationId).toList());
        var text = TemplateRenderer.render(x.get(0).template(), x.get(0).params());
        assertTrue(text.title().contains("CRITICAL") && text.title().contains("PREMATURE_SCHEMA_USE"));
        assertTrue(text.text().contains("Qué hacer") && text.text().contains("tenant: nimbus"));
        assertEquals(text, TemplateRenderer.render(x.get(0).template(), x.get(0).params()), "determinista");
    }

    @Test
    void elAvisoDeUnCambioDiceContraQueSeComparo() {
        // C-2 (docs/diario/08 §8.7): los detalles de vsInUse, con nombres legibles
        var a = assessment("BREAKING_CHANGE", Severity.CRITICAL, "sales", Map.of(
                "readers", "base del rollout r1 desde la v2", "readersComparedWith", "[2]",
                "data", "suelo del wire desde la v1", "dataComparedWith", "[1, 2]", "baseRollout", "r1"),
                NOW.minusSeconds(60), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        var r = PLANNER.plan(a, NOW).get(0);
        var text = TemplateRenderer.render(r.template(), r.params()).text();
        assertTrue(text.contains("lectores comparados: base del rollout r1 desde la v2"), text);
        assertTrue(text.contains("datos comparados: suelo del wire desde la v1"), text);
        assertTrue(text.contains("versiones de los datos: [1, 2]"), text);
        assertTrue(text.contains("mensajes antiguos que siguen en el topic"), "la pista de BREAKING_CHANGE: " + text);
    }

    // ---- agrupación por subject, destinatario y ventana ---------------------------------------------

    private static SchemaAssessment warn(String rule, String subjectName, Instant at, String id, Map<String, String> details) {
        var a = assessment(rule, Severity.WARNING, "sales", details, at, io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        return SchemaAssessment.newBuilder(a).setSubjectName(subjectName)
                .setHeader(EventHeader.newBuilder(a.getHeader()).setEventId(id).build()).build();
    }

    @Test
    void variosJuiciosDelMismoSubjectVanEnUnSoloResumenPorDestinatario() {
        Instant t0 = Instant.parse("2026-11-12T11:00:00Z"); // inicio de ventana de 10 min
        var x = warn("COMPAT_DRIFT", "bss.sales.quote.v1-value", t0.plusSeconds(10), "a1", Map.of());
        var y = warn("UNANNOUNCED_BACKWARD_CHANGE", "bss.sales.quote.v1-value", t0.plusSeconds(200), "a2", Map.of());
        var z = warn("COMPAT_DRIFT", "bss.sales.offer.v1-value", t0.plusSeconds(30), "a3", Map.of());
        var rs = PLANNER.plan(List.of(x, y, z), t0.plus(Duration.ofMinutes(11)));
        assertEquals(2, rs.size(), "un resumen por subject (quote y offer), no tres avisos");
        var quote = rs.stream().filter(r -> r.subjectName().equals("bss.sales.quote.v1-value")).findFirst().orElseThrow();
        assertEquals("ASSESSMENT_DIGEST", quote.template());
        assertEquals("2", quote.params().get("count"));
        var text = TemplateRenderer.render(quote.template(), quote.params());
        assertTrue(text.title().contains("2 aviso(s)") && text.text().contains("COMPAT_DRIFT") && text.text().contains("UNANNOUNCED_BACKWARD_CHANGE"));
    }

    @Test
    void elResumenEsperaAQueSeCierreLaVentanaYEsIdempotente() {
        Instant t0 = Instant.parse("2026-11-12T11:00:00Z");
        var x = warn("COMPAT_DRIFT", "bss.sales.quote.v1-value", t0.plusSeconds(10), "a1", Map.of());
        assertTrue(PLANNER.plan(List.of(x), t0.plusSeconds(300)).isEmpty(), "ventana abierta: aún pueden llegar más");
        var cerrado = PLANNER.plan(List.of(x), t0.plus(Duration.ofMinutes(11)));
        var otro = PLANNER.plan(List.of(x), t0.plus(Duration.ofMinutes(20)));
        assertEquals(cerrado.get(0).notificationId(), otro.get(0).notificationId());
    }

    @Test
    void ventanasDistintasDanResumenesDistintosYLoCriticalNoEspera() {
        Instant t0 = Instant.parse("2026-11-12T11:00:00Z");
        var a = warn("COMPAT_DRIFT", "bss.sales.quote.v1-value", t0.plusSeconds(10), "a1", Map.of());
        var b = warn("COMPAT_DRIFT", "bss.sales.quote.v1-value", t0.plus(Duration.ofMinutes(12)), "a2", Map.of());
        assertEquals(2, PLANNER.plan(List.of(a, b), t0.plus(Duration.ofMinutes(30))).size());
        var crit = assessment("PREMATURE_SCHEMA_USE", Severity.CRITICAL, "sales", Map.of(), t0.plusSeconds(10), io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS);
        var rs = PLANNER.plan(List.of(crit), t0.plusSeconds(20)); // ventana abierta
        assertEquals(List.of("owner-sales", "platform-governance"), to(rs));
        assertEquals("ASSESSMENT", rs.get(0).template(), "individual e inmediato");
    }
}
