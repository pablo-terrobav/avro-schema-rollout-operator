package io.github.pabloterrobav.avrorollout.rollout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import io.github.pabloterrobav.avrorollout.assessor.AssessmentEngine;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutLedger;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.ParticipantStatus;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.Status;
import io.github.pabloterrobav.avrorollout.watcher.SchemasProjection;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.assessments.ChangeClassification;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.rolloutevents.AckType;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/**
 * El coordinador con evaluaciones reales: el volcado de _schemas del lab pasa por el Watcher y el motor de
 * assessments, y sus evaluaciones alimentan al coordinador (escenario 02: ventana BACKWARD de accountcreated).
 */
class RolloutEngineTest {

    private static final String SUBJECT = "bss.customers.accountcreated.v1-value";
    /** Anterior al volcado (CreateTime 2026-11-10): la petición ya existía cuando se abrió la ventana. */
    private static final Instant T0 = Instant.parse("2026-11-09T09:00:00Z");
    private static final Instant D = Instant.parse("2026-12-15T09:00:00Z");
    private static final RolloutPolicy NO_NOTICE = new RolloutPolicy(0, false);

    private static List<SchemaAssessment> assessments() throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        AssessmentEngine e = new AssessmentEngine("bss", "test");
        List<SchemaAssessment> out = new ArrayList<>();
        for (var r : io.github.pabloterrobav.avrorollout.assessor.DumpFixturesAccess.records("/schemas-dump-bss-full.txt")) {
            for (var kf : p.apply(r, T0)) {
                SchemaFact f = kf.fact();
                out.addAll(e.onFact(f, T0.toEpochMilli()));
            }
        }
        return out;
    }

    private static RolloutEngine engine(RolloutPolicy policy) {
        return new RolloutEngine("bss", "test", policy);
    }

    private static String requested(RolloutEngine e, Instant now) {
        return e.request(SUBJECT, D, "equipo-customers", "quitar email", List.of("billing-app", "crm-sync"),
                List.of("#customers"), "ana", now).get(0).getRolloutId();
    }

    private static List<RolloutEvent> feed(RolloutEngine e, List<SchemaAssessment> as) {
        List<RolloutEvent> out = new ArrayList<>();
        as.forEach(a -> out.addAll(e.onAssessment(a, T0)));
        return out;
    }

    private static List<Existing> liveSchemas() {
        return List.of(new Existing(2, new Schema.Parser().parse(
                "{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}")));
    }

    private static final String READER_OK =
            "{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}";
    private static final String READER_KO =
            "{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"extra\",\"type\":\"string\"}]}";

    // ---- petición -----------------------------------------------------------------------------

    @Test
    void laPeticionExigeParticipantesMotivoYPreaviso() {
        var e = engine(RolloutPolicy.defaults());
        assertThrows(RolloutRejectedException.class, () -> e.request(SUBJECT, D, "o", "motivo", List.of(), List.of(), "ana", T0));
        assertThrows(RolloutRejectedException.class, () -> e.request(SUBJECT, D, "o", " ", List.of("g"), List.of(), "ana", T0));
        var corto = assertThrows(RolloutRejectedException.class,
                () -> e.request(SUBJECT, T0.plusSeconds(86400), "o", "m", List.of("g"), List.of(), "ana", T0));
        assertTrue(corto.getMessage().contains("preaviso"));
        assertTrue(e.all().isEmpty(), "una orden rechazada no deja estado");
    }

    @Test
    void sinAprobacionRequeridaLaPeticionQuedaAprobadaYConParticipantes() {
        var e = engine(NO_NOTICE);
        var events = e.request(SUBJECT, D, "o", "m", List.of("a", "b"), List.of(), "ana", T0);
        assertEquals(List.of(RolloutEventType.ROLLOUT_REQUESTED, RolloutEventType.PARTICIPANT_ADDED,
                RolloutEventType.PARTICIPANT_ADDED, RolloutEventType.ROLLOUT_APPROVED),
                events.stream().map(x -> x.getHeader().getEventType()).toList());
        assertEquals(Status.APPROVED, e.state(events.get(0).getRolloutId()).status());
    }

    @Test
    void conAprobacionRequeridaEspera() {
        var e = engine(new RolloutPolicy(0, true));
        String id = requested(e, T0);
        assertEquals(Status.REQUESTED, e.state(id).status());
        e.approve(id, "gobierno", T0);
        assertEquals(Status.APPROVED, e.state(id).status());
        assertThrows(RolloutRejectedException.class, () -> e.approve(id, "gobierno", T0));
    }

    @Test
    void noPuedeHaberDosRolloutsActivosDelMismoSubject() {
        var e = engine(NO_NOTICE);
        String id = requested(e, T0);
        assertThrows(RolloutRejectedException.class, () -> requested(e, T0.plusSeconds(5)));
        e.cancel(id, "ana", "ya no", T0);
        requested(e, T0.plusSeconds(10)); // cerrado el anterior, se puede abrir otro
    }

    // ---- anuncio desde las evaluaciones ---------------------------------------------------------

    @Test
    void laVentanaCerradaConUnaVersionBackwardOnlyAnunciaElRollout() throws IOException {
        var e = engine(NO_NOTICE);
        String id = requested(e, T0);
        var events = feed(e, assessments());
        assertEquals(1, events.size());
        var announced = events.get(0);
        assertEquals(RolloutEventType.ROLLOUT_ANNOUNCED, announced.getHeader().getEventType());
        assertEquals(2, announced.getRolloutAnnounced().getVersion());
        assertTrue(announced.getRolloutAnnounced().getContentFingerprint() != null);
        assertEquals(Status.AWAITING_CONSUMERS, e.state(id).status());
        assertEquals(announced.getRolloutAnnounced().getAssessmentEventId(), announced.getHeader().getCausationId());
    }

    /** Las evaluaciones con la clasificación de la v2 de accountcreated cambiada por {@code change}. */
    private static List<SchemaAssessment> withV2(java.util.function.UnaryOperator<
            platform.schemaecosystem.v1.assessments.SchemaChangeClassified> change) throws IOException {
        return assessments().stream().map(a -> {
            var c = a.getSchemaChangeClassified();
            if (c == null || !SUBJECT.equals(a.getSubjectName()) || c.getVersion() != 2) {
                return a;
            }
            return SchemaAssessment.newBuilder(a).setSchemaChangeClassified(change.apply(c)).build();
        }).toList();
    }

    @Test
    void elAnuncioDecideConVsInUseNoConVsLive() throws IOException {
        // C-2 (docs/diario/08 §8.8): si frente a lo que está en uso la v2 es FULL, no hay nada que anunciar
        var e = engine(NO_NOTICE);
        String id = requested(e, T0);
        var events = feed(e, withV2(c -> {
            assertEquals(ChangeClassification.BACKWARD_ONLY, c.getVsInUse().getChangeClass(), "el motor ya lo rellena");
            return platform.schemaecosystem.v1.assessments.SchemaChangeClassified.newBuilder(c)
                    .setVsInUse(platform.schemaecosystem.v1.assessments.InUseComparison.newBuilder(c.getVsInUse())
                            .setChangeClass(ChangeClassification.FULL).build()).build();
        }));
        assertTrue(events.isEmpty());
        assertEquals(Status.APPROVED, e.state(id).status());
    }

    @Test
    void sinVsInUseElAnuncioUsaVsLive() throws IOException {
        // una evaluación sin vsInUse (esquema ilegible): se usa vsLive, como antes
        var e = engine(NO_NOTICE);
        requested(e, T0);
        var events = feed(e, withV2(c -> platform.schemaecosystem.v1.assessments.SchemaChangeClassified.newBuilder(c)
                .setVsInUse(null).build()));
        assertEquals(1, events.size());
        assertEquals(RolloutEventType.ROLLOUT_ANNOUNCED, events.get(0).getHeader().getEventType());
    }

    @Test
    void unaVentanaAnteriorALaPeticionNoLaAnuncia() throws IOException {
        var e = engine(NO_NOTICE);
        requested(e, Instant.parse("2026-12-01T00:00:00Z")); // posterior al volcado
        assertTrue(feed(e, assessments()).isEmpty());
    }

    @Test
    void sinPeticionAprobadaNoSeAnunciaNada() throws IOException {
        var e = engine(new RolloutPolicy(0, true));
        String id = requested(e, T0); // sigue en REQUESTED
        assertTrue(feed(e, assessments()).isEmpty());
        assertEquals(Status.REQUESTED, e.state(id).status());
    }

    // ---- acks y flujo completo --------------------------------------------------------------------

    private static RolloutEngine announced(String[] idOut) throws IOException {
        var e = engine(NO_NOTICE);
        idOut[0] = requested(e, T0);
        feed(e, assessments());
        return e;
    }

    @Test
    void elAckVerifiedSeEvaluaContraLasVersionesVivas() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        var ko = e.submitAck(id[0], "billing-app", AckType.VERIFIED, READER_KO, null, "bea", liveSchemas(), T0);
        assertEquals("REJECTED", ko.get(1).getConsumerAckEvaluated().getResult().name());
        assertTrue(ko.get(1).getConsumerAckEvaluated().getReasons().get(0).contains("v2"));
        assertEquals(ParticipantStatus.REJECTED, e.state(id[0]).participants().get("billing-app"));
        var ok = e.submitAck(id[0], "billing-app", AckType.VERIFIED, READER_OK, null, "bea", liveSchemas(), T0.plusSeconds(1));
        assertEquals("ACCEPTED", ok.get(1).getConsumerAckEvaluated().getResult().name());
        assertTrue(ok.get(0).getConsumerAckSubmitted().getReaderContentFingerprint() != null);
        assertEquals(Status.AWAITING_CONSUMERS, e.state(id[0]).status(), "falta crm-sync");
    }

    @Test
    void flujoCompletoHastaCompleted() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        e.submitAck(id[0], "billing-app", AckType.VERIFIED, READER_OK, null, "bea", liveSchemas(), T0);
        var last = e.submitAck(id[0], "crm-sync", AckType.DECLARED, null, null, "carlos", liveSchemas(), T0);
        assertEquals(RolloutEventType.ROLLOUT_READY, last.get(last.size() - 1).getHeader().getEventType());
        assertEquals(Status.READY, e.state(id[0]).status());
        e.reportReleased(id[0], "ana", T0);
        assertEquals(Status.RELEASED, e.state(id[0]).status());
        e.complete(id[0], "ana", T0);
        assertEquals(Status.COMPLETED, e.state(id[0]).status());
    }

    @Test
    void elProductorSoloLiberaEnReady() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        assertThrows(RolloutRejectedException.class, () -> e.reportReleased(id[0], "ana", T0));
    }

    @Test
    void notAffectedYWaiverExigenJustificacion() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        var r = e.submitAck(id[0], "billing-app", AckType.NOT_AFFECTED, null, "", "bea", liveSchemas(), T0);
        assertEquals("REJECTED", r.get(1).getConsumerAckEvaluated().getResult().name());
        assertThrows(RolloutRejectedException.class, () -> e.waive(id[0], "billing-app", "gob", " ", T0));
        e.submitAck(id[0], "billing-app", AckType.NOT_AFFECTED, null, "usa GenericRecord", "bea", liveSchemas(), T0.plusSeconds(1));
        var w = e.waive(id[0], "crm-sync", "gob", "servicio retirado", T0);
        assertEquals(RolloutEventType.ROLLOUT_READY, w.get(w.size() - 1).getHeader().getEventType());
        assertEquals(List.of("crm-sync"), w.get(w.size() - 1).getRolloutReady().getWaivedParticipants());
    }

    @Test
    void unAckDeAlguienQueNoEsParticipanteSeRechaza() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        assertThrows(RolloutRejectedException.class,
                () -> e.submitAck(id[0], "otro", AckType.DECLARED, null, null, "x", liveSchemas(), T0));
    }

    // ---- reloj y plazo ----------------------------------------------------------------------------------

    @Test
    void llegarADSinEstarListoPasaAOverdueUnaSolaVezYAmpliarVuelveAEsperar() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        assertTrue(e.tick(D.minusSeconds(1)).isEmpty());
        var overdue = e.tick(D);
        assertEquals(1, overdue.size());
        assertEquals(List.of("billing-app", "crm-sync"), overdue.get(0).getRolloutOverdue().getPending());
        assertTrue(e.tick(D.plusSeconds(60)).isEmpty(), "una sola vez por fecha");
        assertThrows(RolloutRejectedException.class, () -> e.extend(id[0], D.minusSeconds(5), "ana", "x", D));
        e.extend(id[0], D.plusSeconds(86400 * 7), "ana", "los consumidores piden más tiempo", D);
        assertEquals(Status.AWAITING_CONSUMERS, e.state(id[0]).status());
        assertEquals(1, e.tick(D.plusSeconds(86400 * 7)).size(), "vence otra vez con la nueva fecha");
    }

    // ---- cancelación y reproducción -----------------------------------------------------------------------

    @Test
    void cancelarTrasAnunciarIndicaLaVersionQueHayQueBorrar() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        var c = e.cancel(id[0], "ana", "se retrasa el cambio", T0);
        assertEquals(2, c.get(0).getRolloutCancelled().getSoftDeleteVersion());
        assertThrows(RolloutRejectedException.class, () -> e.cancel(id[0], "ana", "otra vez", T0));
    }

    @Test
    void reproducirLosEventosReconstruyeElMismoEstado() throws IOException {
        var original = engine(NO_NOTICE);
        List<RolloutEvent> events = new ArrayList<>(original.request(SUBJECT, D, "o", "m",
                List.of("billing-app", "crm-sync"), List.of(), "ana", T0));
        String id = events.get(0).getRolloutId();
        events.addAll(feed(original, assessments()));
        events.addAll(original.submitAck(id, "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0));

        var fresh = engine(NO_NOTICE);
        events.forEach(fresh::apply);
        var a = original.state(id);
        var b = fresh.state(id);
        assertEquals(a.status(), b.status());
        assertEquals(a.participants(), b.participants());
        assertEquals(a.announcedVersion(), b.announcedVersion());
        assertEquals(a.releaseDate(), b.releaseDate());
    }

    @Test
    void losEventIdDeLoQueDecideElCoordinadorSonDeterministas() throws IOException {
        var one = engine(NO_NOTICE);
        var two = engine(NO_NOTICE);
        requested(one, T0);
        requested(two, T0);
        assertEquals(feed(one, assessments()).get(0).getHeader().getEventId(),
                feed(two, assessments()).get(0).getHeader().getEventId());
    }

    @Test
    void laEvaluacionesDeOtraVersionDeReglasSeIgnoran() throws IOException {
        var e = engine(NO_NOTICE);
        requested(e, T0);
        var old = assessments().stream().map(a -> SchemaAssessment.newBuilder(a).setRulesetVersion("1").build()).toList();
        assertTrue(feed(e, old).isEmpty(), "las de reglas anteriores son historia y no anuncian nada");
        assertEquals(1, feed(e, assessments()).size());
    }

    // ---- participantes del lineage (opción B) ------------------------------------------------------------

    @Test
    void laPeticionPuedeLlevarParticipantesObservadosDelLineage() {
        var e = engine(NO_NOTICE);
        var events = e.request(SUBJECT, D, "o", "m", List.of("billing-app"), List.of("billing-app", "crm-sync"),
                List.of(), "ana", T0);
        var added = events.stream().filter(x -> x.getHeader().getEventType() == RolloutEventType.PARTICIPANT_ADDED)
                .map(x -> x.getParticipantAdded().getParticipant() + ":" + x.getParticipantAdded().getSource()).toList();
        assertEquals(List.of("billing-app:DECLARED_IN_REQUEST", "crm-sync:OBSERVED"), added,
                "un group declarado y observado cuenta una vez, como declarado");
        // solo con lineage tambien vale; sin nada, no
        var e2 = engine(NO_NOTICE);
        e2.request(SUBJECT, D, "o", "m", List.of(), List.of("crm-sync"), List.of(), "ana", T0);
        assertThrows(RolloutRejectedException.class,
                () -> engine(NO_NOTICE).request(SUBJECT, D, "o", "m", List.of(), List.of(), List.of(), "ana", T0));
    }

    @Test
    void unGroupNuevoDelLineageSeAnadeAunConElRolloutAnunciado() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        var added = e.observeLineage(java.util.Map.of(SUBJECT, java.util.Set.of("billing-app", "analytics-batch")), T0);
        assertEquals(1, added.size(), "billing-app ya era participante");
        assertEquals("analytics-batch", added.get(0).getParticipantAdded().getParticipant());
        assertEquals("OBSERVED", added.get(0).getParticipantAdded().getSource());
        assertEquals(ParticipantStatus.PENDING, e.state(id[0]).participants().get("analytics-batch"));
        assertTrue(e.observeLineage(java.util.Map.of(SUBJECT, java.util.Set.of("analytics-batch")), T0).isEmpty(),
                "idempotente");
        // y ahora READY tambien lo espera
        e.submitAck(id[0], "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0);
        e.submitAck(id[0], "crm-sync", AckType.DECLARED, null, null, "c", liveSchemas(), T0);
        assertEquals(Status.AWAITING_CONSUMERS, e.state(id[0]).status(), "falta analytics-batch");
    }

    @Test
    void elLineageSoloAnadeEnRolloutsAbiertosAntesDeReady() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        e.submitAck(id[0], "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0);
        e.submitAck(id[0], "crm-sync", AckType.DECLARED, null, null, "c", liveSchemas(), T0);
        assertEquals(Status.READY, e.state(id[0]).status());
        assertTrue(e.observeLineage(java.util.Map.of(SUBJECT, java.util.Set.of("tarde")), T0).isEmpty());
        // otro subject no se toca
        var e2 = engine(NO_NOTICE);
        requested(e2, T0);
        assertTrue(e2.observeLineage(java.util.Map.of("bss.otro.v1-value", java.util.Set.of("x")), T0).isEmpty());
    }

    @Test
    void unGroupQueSeVaNoSeRetiraSoloDelRollout() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        e.observeLineage(java.util.Map.of(SUBJECT, java.util.Set.of("temporal")), T0);
        e.observeLineage(java.util.Map.of(), T0.plusSeconds(60)); // el lineage ya no lo ve
        assertEquals(ParticipantStatus.PENDING, e.state(id[0]).participants().get("temporal"),
                "sigue pendiente: hay que confirmar o dispensarlo (waiver)");
    }

    // ---- wire (sampler) -------------------------------------------------------------------------

    private static WireEvidence wireSees(int version, Instant at) {
        return (subject, v) -> v == version && subject.equals(SUBJECT) ? java.util.Optional.of(at) : java.util.Optional.empty();
    }

    @Test
    void laVersionEnElWireAntesDeReadyEsUnaViolacionUnaSolaVez() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        e.submitAck(id[0], "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0);
        var events = e.observeWire(wireSees(2, T0.plusSeconds(30)), T0.plusSeconds(60));
        assertEquals(1, events.size());
        var v = events.get(0);
        assertEquals(RolloutEventType.ROLLOUT_VIOLATION_DETECTED, v.getHeader().getEventType());
        assertEquals(List.of("crm-sync"), v.getRolloutViolationDetected().getPending());
        assertEquals(T0.plusSeconds(30), e.state(id[0]).violationAt());
        assertEquals(Status.AWAITING_CONSUMERS, e.state(id[0]).status(), "la violación no cambia el estado");
        assertTrue(e.observeWire(wireSees(2, T0.plusSeconds(30)), T0.plusSeconds(90)).isEmpty());
    }

    @Test
    void sinNadaEnElWireNoPasaNada() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        assertTrue(e.observeWire(WireEvidence.NONE, T0).isEmpty());
        assertTrue(e.observeWire(wireSees(1, T0), T0).isEmpty(), "otra versión no cuenta");
    }

    @Test
    void enReadyLaVersionEnElWireEsLaLiberacion() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        e.submitAck(id[0], "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0);
        e.submitAck(id[0], "crm-sync", AckType.DECLARED, null, null, "c", liveSchemas(), T0);
        var events = e.observeWire(wireSees(2, T0.plusSeconds(30)), T0.plusSeconds(60));
        assertEquals(1, events.size());
        assertEquals(RolloutEventType.ROLLOUT_RELEASED, events.get(0).getHeader().getEventType());
        assertEquals("wire-sampler", events.get(0).getRolloutReleased().getReportedBy());
        assertEquals(Status.RELEASED, e.state(id[0]).status());
        assertTrue(e.observeWire(wireSees(2, T0.plusSeconds(30)), T0.plusSeconds(90)).isEmpty());
    }

    // ---- monitorización y rollback --------------------------------------------------------------

    private static final RolloutPolicy MON = new RolloutPolicy(0, false, java.time.Duration.ofHours(1), 100);

    private RolloutEngine released(String[] id) throws IOException {
        var e = new RolloutEngine("bss", "test", MON);
        id[0] = requested(e, T0);
        feed(e, assessments());
        e.submitAck(id[0], "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0);
        e.submitAck(id[0], "crm-sync", AckType.DECLARED, null, null, "c", liveSchemas(), T0);
        e.reportReleased(id[0], "equipo-customers", T0.plusSeconds(10));
        return e;
    }

    private static java.util.Map<String, java.util.Map<String, GroupHealth>> health(String id, String who,
                                                                                               long lag, boolean attached) {
        return java.util.Map.of(id, java.util.Map.of(who, new GroupHealth(lag, attached)));
    }

    @Test
    void unLagAltoTrasLiberarEsUnaAnomaliaUnaSolaVezYBloqueaElCierreAutomatico() throws IOException {
        String[] id = new String[1];
        var e = released(id);
        var ev = e.observeMonitoring(health(id[0], "crm-sync", 500, true), T0.plusSeconds(60));
        assertEquals(1, ev.size());
        assertEquals(RolloutEventType.ROLLOUT_ANOMALY_DETECTED, ev.get(0).getHeader().getEventType());
        assertEquals("LAG", ev.get(0).getRolloutAnomalyDetected().getKind());
        assertEquals(500L, ev.get(0).getRolloutAnomalyDetected().getLag());
        assertTrue(e.observeMonitoring(health(id[0], "crm-sync", 900, true), T0.plusSeconds(120)).isEmpty());
        assertTrue(e.observeMonitoring(health(id[0], "billing-app", 0, true), T0.plus(java.time.Duration.ofHours(3))).isEmpty(),
                "con una anomalía abierta no se completa solo");
        assertEquals(Status.RELEASED, e.state(id[0]).status());
    }

    @Test
    void unGroupQueDesapareceEsUnaAnomalia() throws IOException {
        String[] id = new String[1];
        var e = released(id);
        var ev = e.observeMonitoring(health(id[0], "crm-sync", 0, false), T0.plusSeconds(60));
        assertEquals("GROUP_GONE", ev.get(0).getRolloutAnomalyDetected().getKind());
    }

    @Test
    void sinAnomaliasLaVentanaCompletaElRolloutSola() throws IOException {
        String[] id = new String[1];
        var e = released(id);
        var sano = health(id[0], "crm-sync", 5, true);
        assertTrue(e.observeMonitoring(sano, T0.plusSeconds(600)).isEmpty(), "dentro de la ventana no se completa");
        var ev = e.observeMonitoring(sano, T0.plusSeconds(10).plus(java.time.Duration.ofHours(1)));
        assertEquals(1, ev.size());
        assertEquals("monitoring", ev.get(0).getRolloutCompleted().getCompletedBy());
        assertEquals(Status.COMPLETED, e.state(id[0]).status());
    }

    @Test
    void rollbackSoloEnReleasedYConMotivoYLiberaElSubject() throws IOException {
        String[] id = new String[1];
        var fresh = new RolloutEngine("bss", "test", MON);
        id[0] = requested(fresh, T0);
        assertThrows(RolloutRejectedException.class, () -> fresh.rollback(id[0], "ana", "x", T0));
        var e = released(id);
        assertThrows(RolloutRejectedException.class, () -> e.rollback(id[0], "ana", " ", T0));
        var ev = e.rollback(id[0], "equipo-customers", "errores en crm-sync", T0.plusSeconds(100));
        assertEquals(RolloutEventType.ROLLOUT_ROLLED_BACK, ev.get(0).getHeader().getEventType());
        assertEquals(Status.ROLLED_BACK, e.state(id[0]).status());
        assertTrue(e.state(id[0]).terminal());
        requested(e, T0.plusSeconds(200)); // el subject queda libre para otro rollout
    }

    @Test
    void laMonitorizacionSoloTocaRolloutsLiberados() throws IOException {
        String[] id = new String[1];
        var e = announced(id);
        assertTrue(e.observeMonitoring(health(id[0], "crm-sync", 9999, true), T0.plusSeconds(60)).isEmpty());
    }

    // ---- libro de rollouts: READY y cierre por rollback ---------------------------------------------

    @Test
    void elLibroAutorizaElUsoSoloDesdeReadyYSeCierraConElRollback() throws IOException {
        var e = new RolloutEngine("bss", "test", MON);
        var ledger = new RolloutLedger();
        List<RolloutEvent> all = new ArrayList<>(e.request(SUBJECT, D, "equipo-customers", "quitar email",
                List.of("billing-app", "crm-sync"), List.of(), "ana", T0));
        String id = all.get(0).getRolloutId();
        all.addAll(feed(e, assessments()));
        assertTrue(ledger.readyRollout(SUBJECT, 2, T0.plusSeconds(5)).isEmpty());
        all.addAll(e.submitAck(id, "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0.plusSeconds(10)));
        all.addAll(e.submitAck(id, "crm-sync", AckType.DECLARED, null, null, "c", liveSchemas(), T0.plusSeconds(20)));
        all.addAll(e.reportReleased(id, "equipo-customers", T0.plusSeconds(30)));
        all.forEach(ledger::apply);
        assertTrue(ledger.readyRollout(SUBJECT, 2, T0.plusSeconds(15)).isEmpty(), "antes de READY no autoriza");
        assertEquals(id, ledger.readyRollout(SUBJECT, 2, T0.plusSeconds(25)).orElseThrow());
        var rb = e.rollback(id, "equipo-customers", "lag", T0.plusSeconds(100));
        rb.forEach(ledger::apply);
        assertTrue(ledger.readyRollout(SUBJECT, 2, T0.plusSeconds(200)).isEmpty(), "tras el rollback ya no cubre nada");
        assertTrue(ledger.readyRollout(SUBJECT, 3, T0.plusSeconds(25)).isEmpty(), "otra versión no está autorizada");
        assertTrue(ledger.activeRollout(SUBJECT, T0.plusSeconds(200)).isEmpty(), "ni como rollout activo");
    }

    @Test
    void trasCompletarLaVersionSigueAutorizadaParaUnTenantNuevo() throws IOException {
        var e = new RolloutEngine("bss", "test", MON);
        var ledger = new RolloutLedger();
        List<RolloutEvent> all = new ArrayList<>(e.request(SUBJECT, D, "equipo-customers", "quitar email",
                List.of("billing-app"), List.of(), "ana", T0));
        String id = all.get(0).getRolloutId();
        all.addAll(feed(e, assessments()));
        all.addAll(e.submitAck(id, "billing-app", AckType.DECLARED, null, null, "b", liveSchemas(), T0.plusSeconds(10)));
        all.addAll(e.reportReleased(id, "equipo-customers", T0.plusSeconds(30)));
        all.addAll(e.complete(id, "ana", T0.plusSeconds(60)));
        all.forEach(ledger::apply);
        assertEquals(id, ledger.readyRollout(SUBJECT, 2, T0.plusSeconds(100000)).orElseThrow());
    }
}
