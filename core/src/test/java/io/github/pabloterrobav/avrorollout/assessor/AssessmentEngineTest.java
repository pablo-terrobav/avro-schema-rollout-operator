package io.github.pabloterrobav.avrorollout.assessor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import io.github.pabloterrobav.avrorollout.rollout.RolloutEngine;
import io.github.pabloterrobav.avrorollout.rollout.RolloutPolicy;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutLedger;
import io.github.pabloterrobav.avrorollout.watcher.SchemasProjection;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.ChangeClassification;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/** El motor con los hechos que produce el Watcher sobre el volcado real del lab (escenarios 02/03). */
class AssessmentEngineTest {

    private static final Instant NOW = Instant.parse("2026-11-12T10:00:00Z");
    private static final String TRANSITIVE = "bss.lab.transitive.v1-value";

    private static List<SchemaFact> facts() throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        List<SchemaFact> out = new ArrayList<>();
        for (var r : DumpFixtures.records("/schemas-dump-bss-full.txt")) {
            p.apply(r, NOW).forEach(kf -> out.add(kf.fact()));
        }
        return out;
    }

    private static List<SchemaAssessment> run(List<SchemaFact> facts) {
        AssessmentEngine e = new AssessmentEngine("bss", "test");
        List<SchemaAssessment> out = new ArrayList<>();
        facts.forEach(f -> out.addAll(e.onFact(f, NOW.toEpochMilli())));
        return out;
    }

    private static SchemaAssessment classified(List<SchemaAssessment> all, String subject, int version) {
        return all.stream().filter(a -> subject.equals(a.getSubjectName())
                        && a.getSchemaChangeClassified() != null
                        && a.getSchemaChangeClassified().getVersion() == version)
                .findFirst().orElseThrow();
    }

    @Test
    void laPrimeraVersionNoTieneBaseYNoEsFull() throws IOException {
        var v1 = classified(run(facts()), TRANSITIVE, 1).getSchemaChangeClassified();
        assertEquals(ChangeClassification.NO_BASELINE, v1.getVsPrevious().getChangeClass());
        assertEquals(ChangeClassification.NO_BASELINE, v1.getVsLive().getChangeClass());
        assertEquals(ChangeClassification.NO_BASELINE, v1.getVsAll().getChangeClass());
    }

    @Test
    void v3DeLaVentanaSeVeFullFrenteAVivasPeroBackwardOnlyFrenteATodas() throws IOException {
        var v3 = classified(run(facts()), TRANSITIVE, 3).getSchemaChangeClassified();
        assertEquals(ChangeClassification.FULL, v3.getVsPrevious().getChangeClass());
        assertEquals(ChangeClassification.FULL, v3.getVsLive().getChangeClass());
        assertEquals(ChangeClassification.BACKWARD_ONLY, v3.getVsAll().getChangeClass());
        assertEquals("FORWARD_TRANSITIVE", v3.getCompatibilityInForce());
    }

    @Test
    void elSoftDeleteQueEvitaLaComprobacionTransitivaSeDenuncia() throws IOException {
        var violations = run(facts()).stream()
                .filter(a -> a.getHeader().getEventType() == AssessmentType.POLICY_VIOLATION_DETECTED)
                .filter(a -> TRANSITIVE.equals(a.getSubjectName())).toList();
        var bypass = violations.stream().filter(a -> "SOFT_DELETE_BYPASS".equals(a.getPolicyViolation().getRuleId()))
                .toList();
        assertEquals(1, bypass.size());
        assertEquals(3, bypass.get(0).getPolicyViolation().getVersion());
        assertTrue(bypass.get(0).getBasedOn().size() >= 2, "debe apoyarse en el hecho y en las versiones comparadas");
    }

    @Test
    void cambiarLaCompatibilidadFueraDeForwardEsDrift() throws IOException {
        var drift = run(facts()).stream()
                .filter(a -> a.getPolicyViolation() != null && "COMPAT_DRIFT".equals(a.getPolicyViolation().getRuleId()))
                .toList();
        assertTrue(drift.stream().anyMatch(a -> "bss.customers.accountcreated.v1-value".equals(a.getSubjectName())),
                "el subject pasó a BACKWARD en el escenario 02");
        assertTrue(drift.stream().allMatch(a -> a.getPolicyViolation().getDetails().get("effective") != null));
    }

    @Test
    void reproducirLosHechosDaLosMismosEventIds() throws IOException {
        var first = run(facts()).stream().map(a -> a.getHeader().getEventId()).toList();
        var second = run(facts()).stream().map(a -> a.getHeader().getEventId()).toList();
        assertEquals(first, second);
        assertEquals(first.size(), first.stream().distinct().count(), "sin ids repetidos");
    }

    @Test
    void desdeUnaFotoSeClasificaYSeMarcaFromSnapshot() throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        DumpFixtures.records("/schemas-dump-bss-full.txt").forEach(r -> p.apply(r, NOW));
        var snapshot = p.snapshot(30, NOW).stream().map(kf -> kf.fact()).toList();
        var out = run(snapshot);
        var v3 = classified(out, TRANSITIVE, 3).getSchemaChangeClassified();
        assertTrue(v3.getFromSnapshot());
        assertEquals(ChangeClassification.FULL, v3.getVsLive().getChangeClass());
        assertEquals(ChangeClassification.BACKWARD_ONLY, v3.getVsAll().getChangeClass());
        assertTrue(out.stream().noneMatch(a -> a.getPolicyViolation() != null
                        && !"COMPAT_DRIFT".equals(a.getPolicyViolation().getRuleId())),
                "de una foto no se denuncian violaciones históricas de versiones");
    }

    @Test
    void cerrarLaVentanaBackwardDaSuDuracionYLasVersionesRegistradasDentro() throws IOException {
        var closed = run(facts()).stream().filter(a -> a.getCompatWindowClosed() != null).toList();
        var w = closed.stream().filter(a -> "bss.customers.accountcreated.v1-value".equals(a.getSubjectName()))
                .findFirst().orElseThrow().getCompatWindowClosed();
        assertEquals("BACKWARD", w.getCompatibility());
        assertEquals(List.of(2), w.getVersionsRegistered(), "la v2 se registró dentro de la ventana (offset 5)");
        assertEquals(37L, w.getDurationMs(), "de CONFIG BACKWARD (offset 4) a CONFIG FORWARD (offset 6)");
        assertEquals(AssessmentType.COMPAT_WINDOW_CLOSED, closed.get(0).getHeader().getEventType());
        assertEquals(2, closed.get(0).getBasedOn().size(), "cierre y apertura");
    }

    @Test
    void unSubjectSinCompatibilidadPropiaSeDenuncia() throws IOException {
        var out = run(facts());
        var rule = "SUBJECT_WITHOUT_EXPLICIT_COMPAT";
        assertTrue(out.stream().anyMatch(a -> a.getPolicyViolation() != null
                && rule.equals(a.getPolicyViolation().getRuleId()) && "bss.lab.ping.v1-value".equals(a.getSubjectName())));
        assertTrue(out.stream().noneMatch(a -> a.getPolicyViolation() != null
                && rule.equals(a.getPolicyViolation().getRuleId()) && TRANSITIVE.equals(a.getSubjectName())
                && a.getPolicyViolation().getVersion() == 3), "transitive tenía su CONFIG antes de registrar");
    }

    // ---- cruce con los rollouts (D-117) ---------------------------------------------------------------

    private static final String ACCOUNT = "bss.customers.accountcreated.v1-value";

    /** Ledger con un rollout de accountcreated aprobado en {@code approvedAt}, y cerrado en {@code cancelledAt} si no es null. */
    private static RolloutLedger ledger(Instant approvedAt, Instant cancelledAt) {
        var re = new RolloutEngine("bss", "test", new RolloutPolicy(0, false));
        var ledger = new RolloutLedger();
        var events = new ArrayList<>(re.request(ACCOUNT, Instant.parse("2026-12-15T09:00:00Z"), "o", "m",
                List.of("g"), List.of(), "ana", approvedAt));
        if (cancelledAt != null) {
            events.addAll(re.cancel(events.get(0).getRolloutId(), "ana", "x", cancelledAt));
        }
        events.forEach(ledger::apply);
        return ledger;
    }

    private static List<SchemaAssessment> runWith(RolloutLedger ledger) throws IOException {
        AssessmentEngine e = new AssessmentEngine("bss", "test", ledger);
        List<SchemaAssessment> out = new ArrayList<>();
        facts().forEach(f -> out.addAll(e.onFact(f, NOW.toEpochMilli())));
        return out;
    }

    private static boolean has(List<SchemaAssessment> as, String subject, String rule) {
        return as.stream().anyMatch(a -> a.getPolicyViolation() != null && subject.equals(a.getSubjectName())
                && rule.equals(a.getPolicyViolation().getRuleId()));
    }

    @Test
    void unCambioBackwardCubiertoPorUnRolloutAprobadoNoEsUnaViolacion() throws IOException {
        var rolloutStart = Instant.parse("2026-11-09T09:00:00Z"); // antes de los hechos del volcado
        var out = runWith(ledger(rolloutStart, null));
        assertFalse(has(out, ACCOUNT, "UNANNOUNCED_BACKWARD_CHANGE"));
        assertFalse(has(out, ACCOUNT, "COMPAT_DRIFT"), "bajar a BACKWARD con rollout es la excepción autorizada");
        var v2 = classified(out, ACCOUNT, 2).getSchemaChangeClassified();
        assertEquals(ChangeClassification.BACKWARD_ONLY, v2.getVsLive().getChangeClass(), "la clasificación no cambia");
        String id = v2.getCoordinatedByRollout();
        assertTrue(id != null);
        var window = out.stream().filter(a -> a.getCompatWindowClosed() != null && ACCOUNT.equals(a.getSubjectName()))
                .findFirst().orElseThrow().getCompatWindowClosed();
        assertEquals(id, window.getCoordinatedByRollout());
        assertEquals(AssessmentEngine.RULESET_VERSION, out.get(0).getRulesetVersion());
    }

    @Test
    void sinRolloutLaViolacionSigueIgual() throws IOException {
        var out = run(facts());
        assertTrue(has(out, ACCOUNT, "UNANNOUNCED_BACKWARD_CHANGE"));
        assertTrue(has(out, ACCOUNT, "COMPAT_DRIFT"));
        assertEquals(null, classified(out, ACCOUNT, 2).getSchemaChangeClassified().getCoordinatedByRollout());
    }

    @Test
    void unRolloutAprobadoDespuesDelCambioNoLoCubre() throws IOException {
        var out = runWith(ledger(Instant.parse("2026-12-01T00:00:00Z"), null));
        assertTrue(has(out, ACCOUNT, "UNANNOUNCED_BACKWARD_CHANGE"), "primero se declara y después se abre la ventana");
    }

    @Test
    void unRolloutYaCanceladoNoCubre() throws IOException {
        var out = runWith(ledger(Instant.parse("2026-11-09T09:00:00Z"), Instant.parse("2026-11-09T10:00:00Z")));
        assertTrue(has(out, ACCOUNT, "UNANNOUNCED_BACKWARD_CHANGE"));
    }

    @Test
    void elRolloutDeOtroSubjectNoCubre() throws IOException {
        var out = runWith(ledger(Instant.parse("2026-11-09T09:00:00Z"), null));
        assertTrue(has(out, TRANSITIVE, "SOFT_DELETE_BYPASS"), "el rollout de accountcreated no tapa nada de transitive");
    }
}
