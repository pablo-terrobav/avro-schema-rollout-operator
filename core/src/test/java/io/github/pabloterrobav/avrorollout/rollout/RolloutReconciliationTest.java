package io.github.pabloterrobav.avrorollout.rollout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import io.github.pabloterrobav.avrorollout.assessor.AssessmentEngine;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation.Desired;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation.Step;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.Status;
import io.github.pabloterrobav.avrorollout.watcher.SchemasProjection;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.rolloutevents.AckType;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;

/**
 * Fase 4b (docs/diario/08 §4.6): qué orden da el operador según el recurso y el estado, y las claves de idempotencia. Con las
 * evaluaciones reales del volcado del lab (como {@link RolloutEngineTest}): el rollout llega a anunciarse.
 */
class RolloutReconciliationTest {

    private static final String SUBJECT = "bss.customers.accountcreated.v1-value";
    private static final Instant T0 = Instant.parse("2026-11-09T09:00:00Z");
    private static final Instant D = Instant.parse("2026-12-15T09:00:00Z");
    private static final String CREATED = "1762678800000";   // creationTimestamp del recurso, en milisegundos
    private static final String READER_OK =
            "{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}";
    private static final List<Existing> WRITERS = List.of(new Existing(2, new Schema.Parser().parse(READER_OK)));

    private static Desired desired() {
        return new Desired(SUBJECT, D, "equipo-customers", "quitar email", List.of("billing-app"), false, List.of(),
                null, false, null, null, false, "k8s:equipo-customers/quitar-email");
    }

    private static Desired with(Desired d, Instant release, boolean released, String rollback, String cancel,
                                boolean deleting) {
        return new Desired(d.subject(), release, d.owner(), d.reason(), d.participants(), d.auto(), d.contacts(),
                d.extensionReason(), released, rollback, cancel, deleting, d.by());
    }

    private static RolloutEngine engine() {
        return new RolloutEngine("bss", "test", new RolloutPolicy(0, false));
    }

    /** Da la orden decidida al motor (como haría el operador con el coordinador) y devuelve sus eventos. */
    private static List<RolloutEvent> apply(RolloutEngine e, Step step) {
        Step.Order o = assertInstanceOf(Step.Order.class, step);
        return e.handle(o.order(), s -> WRITERS, T0, o.key());
    }

    private static Optional<io.github.pabloterrobav.avrorollout.rollout.model.RolloutState> state(RolloutEngine e) {
        return Optional.ofNullable(e.all().isEmpty() ? null : e.all().get(0));
    }

    private static void announce(RolloutEngine e) throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        AssessmentEngine a = new AssessmentEngine("bss", "test");
        List<SchemaAssessment> as = new ArrayList<>();
        for (var r : io.github.pabloterrobav.avrorollout.assessor.DumpFixturesAccess.records("/schemas-dump-bss-full.txt")) {
            for (var kf : p.apply(r, T0)) {
                as.addAll(a.onFact(kf.fact(), T0.toEpochMilli()));
            }
        }
        as.forEach(x -> e.onAssessment(x, T0));
    }

    // ---- SchemaRollout ------------------------------------------------------------------------

    @Test
    void sinRolloutSePideConElIdQueSaleDelRecurso() {
        var e = engine();
        var events = apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));

        assertEquals(RolloutEvents.rolloutId("bss", SUBJECT, CREATED), events.get(0).getRolloutId());
        assertEquals(RolloutEvents.rolloutId("bss", SUBJECT, Instant.ofEpochMilli(Long.parseLong(CREATED))),
                events.get(0).getRolloutId(), "la clave es la misma que la hora de la orden en milisegundos");
        assertEquals(Status.APPROVED, state(e).orElseThrow().status());
    }

    @Test
    void conAutoLosParticipantesSalenDelLineage() {
        var e = engine();
        var d = new Desired(SUBJECT, D, "o", "m", List.of(), true, List.of(), null, false, null, null, false, "k8s:x");
        apply(e, RolloutReconciliation.forRollout(d, Optional.empty(), CREATED, "u/1", () -> List.of("crm-sync")));

        assertEquals(List.of("crm-sync"), List.copyOf(state(e).orElseThrow().participants().keySet()));
    }

    @Test
    void yaPedidoYSinCambiosNoHayOrden() {
        var e = engine();
        apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));

        var step = RolloutReconciliation.forRollout(desired(), state(e), CREATED, "u/1", List::of);
        assertTrue(assertInstanceOf(Step.Wait.class, step).why().contains("registre el cambio"));
    }

    @Test
    void unaFechaPosteriorAmplia_yLaMismaClaveDaElMismoEvento() {
        var e = engine();
        apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));
        var later = with(desired(), D.plusSeconds(86400), false, null, null, false);

        var step = RolloutReconciliation.forRollout(later, state(e), CREATED, "u/2", List::of);
        var extended = apply(e, step).get(0);
        assertEquals(RolloutEventType.ROLLOUT_DEADLINE_EXTENDED, extended.getHeader().getEventType());
        assertEquals(D.plusSeconds(86400), state(e).orElseThrow().releaseDate());
        // Otro motor (otra reconciliación tras reiniciar) con la misma clave produce el mismo eventId
        var other = engine();
        apply(other, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));
        var again = apply(other, RolloutReconciliation.forRollout(later, state(other), CREATED, "u/2", List::of));
        assertEquals(extended.getHeader().getEventId(), again.get(0).getHeader().getEventId());
        // Y ya ampliado, no hay más órdenes
        assertInstanceOf(Step.Wait.class, RolloutReconciliation.forRollout(later, state(e), CREATED, "u/2", List::of));
    }

    @Test
    void unaFechaAnteriorNoAcorta() {
        var e = engine();
        apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));
        var step = RolloutReconciliation.forRollout(with(desired(), D.minusSeconds(60), false, null, null, false),
                state(e), CREATED, "u/2", List::of);
        assertTrue(assertInstanceOf(Step.Wait.class, step).why().contains("solo se amplía"));
    }

    @Test
    void borrarElRecursoCancelaDeFormaExplicita() {
        var e = engine();
        apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));

        var cancelled = apply(e, RolloutReconciliation.forRollout(with(desired(), D, false, null, null, true),
                state(e), CREATED, "u/1", List::of)).get(0);
        assertEquals(RolloutEventType.ROLLOUT_CANCELLED, cancelled.getHeader().getEventType());
        assertTrue(cancelled.getRolloutCancelled().getReason().contains("borrado"));
        assertInstanceOf(Step.Done.class, RolloutReconciliation.forRollout(with(desired(), D, false, null, null, true),
                state(e), CREATED, "u/1", List::of));
    }

    @Test
    void borrarSinRolloutOCancelarSinPedirNoDaOrden() {
        assertInstanceOf(Step.Done.class, RolloutReconciliation.forRollout(
                with(desired(), D, false, null, null, true), Optional.empty(), CREATED, "u/1", List::of));
        assertInstanceOf(Step.Done.class, RolloutReconciliation.forRollout(
                with(desired(), D, false, null, "ya no", false), Optional.empty(), CREATED, "u/1", List::of));
    }

    @Test
    void releasedSoloEnReady() throws IOException {
        var e = engine();
        apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));
        var released = with(desired(), D, true, null, null, false);
        // Antes de READY, pedir released no da orden: el recurso espera (no es un rechazo)
        assertInstanceOf(Step.Wait.class, RolloutReconciliation.forRollout(released, state(e), CREATED, "u/2", List::of));

        announce(e);
        String id = state(e).orElseThrow().rolloutId();
        e.handle(new RolloutOrder.Ack(id, "billing-app", AckType.VERIFIED, READER_OK, null, "k8s:x"), s -> WRITERS,
                T0, "ack-uid/1");
        assertEquals(Status.READY, state(e).orElseThrow().status());

        var ev = apply(e, RolloutReconciliation.forRollout(released, state(e), CREATED, "u/2", List::of));
        assertEquals(RolloutEventType.ROLLOUT_RELEASED, ev.get(0).getHeader().getEventType());
        // Tras liberar, borrar el recurso no cancela: espera
        assertTrue(assertInstanceOf(Step.Wait.class, RolloutReconciliation.forRollout(
                with(desired(), D, true, null, null, true), state(e), CREATED, "u/2", List::of)).why()
                .contains("no se cancela"));
    }

    // ---- SchemaRolloutAck y SchemaRolloutWaiver ---------------------------------------------------

    @Test
    void unAckEsperaAlAnuncio_seEnviaUnaVez_yDespuesConsta() throws IOException {
        var e = engine();
        apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));
        String id = state(e).orElseThrow().rolloutId();
        var ack = new RolloutOrder.Ack(id, "billing-app", AckType.VERIFIED, READER_OK, null, "k8s:billing/ack");
        String evaluated = RolloutEvents.eventId("bss", id, RolloutEventType.CONSUMER_ACK_EVALUATED, "billing-app/a/1");

        assertInstanceOf(Step.Wait.class, RolloutReconciliation.forAck(state(e), ack, "a/1", evaluated));
        announce(e);
        var events = apply(e, RolloutReconciliation.forAck(state(e), ack, "a/1", evaluated));
        assertEquals(evaluated, events.get(1).getHeader().getEventId(), "el operador puede calcular el eventId");

        var recorded = assertInstanceOf(Step.Recorded.class,
                RolloutReconciliation.forAck(state(e), ack, "a/1", evaluated));
        assertTrue(recorded.outcome().accepted());
        assertEquals(Status.READY, state(e).orElseThrow().status());
    }

    @Test
    void unaDispensaSeAplicaUnaVez() throws IOException {
        var e = engine();
        apply(e, RolloutReconciliation.forRollout(desired(), Optional.empty(), CREATED, "u/1", List::of));
        String id = state(e).orElseThrow().rolloutId();
        var waive = new RolloutOrder.Waive(id, "billing-app", "se retira el consumidor", "k8s:gobierno/w");
        announce(e);

        apply(e, RolloutReconciliation.forWaiver(state(e), waive, "w/1"));
        assertInstanceOf(Step.Done.class, RolloutReconciliation.forWaiver(state(e), waive, "w/1"));
        assertEquals(Status.READY, state(e).orElseThrow().status());
    }

    @Test
    void sinClaveLasOrdenesSiguenUsandoLaHora() throws IOException {
        var e = engine();
        String id = e.request(SUBJECT, D, "o", "m", List.of("billing-app"), List.of(), "ana", T0).get(0).getRolloutId();
        assertEquals(RolloutEvents.rolloutId("bss", SUBJECT, T0), id);
        announce(e);
        var a = e.handle(new RolloutOrder.Ack(id, "billing-app", AckType.DECLARED, null, null, "ana"), s -> WRITERS, T0);
        assertEquals(RolloutEvents.eventId("bss", id, RolloutEventType.CONSUMER_ACK_SUBMITTED,
                "billing-app/" + T0.toEpochMilli()), a.get(0).getHeader().getEventId());
    }
}
