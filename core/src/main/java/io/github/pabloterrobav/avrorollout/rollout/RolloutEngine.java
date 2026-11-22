package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.rolloutevents.AckType;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

/**
 * Coordinador de rollouts (docs/diario/03): máquina de estados de las excepciones BACKWARD coordinadas. Clase pura, sin E/S.
 * Es una <b>fachada</b> que compone las piezas, cada una con su responsabilidad:
 *
 * <ul>
 *   <li>{@link RolloutProjection}: el estado, fold de los eventos ({@link #apply}). Al arrancar se reproducen los
 *       eventos publicados y el motor queda exactamente donde estaba.</li>
 *   <li>{@link RolloutOrders}: órdenes de personas, validadas; si no valen, {@link RolloutRejectedException}.</li>
 *   <li>{@link RolloutObservations}: evaluaciones (anuncio), lineage, wire y monitorización.</li>
 *   <li>{@link RolloutClock}: vencimientos.</li>
 *   <li>{@link RolloutEvents}: construcción de los eventos y sus {@code eventId}.</li>
 * </ul>
 * Todas las entradas devuelven los eventos aceptados, ya aplicados al estado.
 */
public final class RolloutEngine {

    private final RolloutProjection projection = new RolloutProjection();
    private final RolloutOrders orders;
    private final RolloutObservations observations;
    private final RolloutClock clock;

    public RolloutEngine(String cluster, String componentVersion, RolloutPolicy policy) {
        RolloutEvents events = new RolloutEvents(cluster, componentVersion);
        this.orders = new RolloutOrders(projection, events, policy);
        this.observations = new RolloutObservations(projection, events, policy);
        this.clock = new RolloutClock(projection, events);
    }

    public static String rolloutId(String cluster, String subjectName, Instant requestedAt) {
        return RolloutEvents.rolloutId(cluster, subjectName, requestedAt);
    }

    /** El estado de un rollout, o {@link RolloutRejectedException} si no existe. */
    public RolloutState state(String rolloutId) {
        return orders.state(rolloutId);
    }

    public List<RolloutState> all() {
        return projection.all();
    }

    public RolloutProjection projection() {
        return projection;
    }

    /** Aplica un evento al estado (los propios y los releídos valen igual). */
    public void apply(RolloutEvent e) {
        projection.apply(e);
    }

    // ---- órdenes ------------------------------------------------------------------------------

    /** Una orden tipada ({@link RolloutOrder}); ver {@link RolloutOrders#handle}. */
    public List<RolloutEvent> handle(RolloutOrder order, Function<RolloutState, List<Existing>> writers, Instant now) {
        return orders.handle(order, writers, now);
    }

    /** Con clave de idempotencia (el operador); ver {@link RolloutOrders#handle(RolloutOrder, Function, Instant, String)}. */
    public List<RolloutEvent> handle(RolloutOrder order, Function<RolloutState, List<Existing>> writers, Instant now,
                                     String key) {
        return orders.handle(order, writers, now, key);
    }

    public List<RolloutEvent> request(String subjectName, Instant releaseDate, String owner, String reason,
                                      List<String> participants, List<String> contacts, String requestedBy, Instant now) {
        return orders.request(subjectName, releaseDate, owner, reason, participants, List.of(), contacts, requestedBy, now);
    }

    public List<RolloutEvent> request(String subjectName, Instant releaseDate, String owner, String reason,
                                      List<String> participants, List<String> observed, List<String> contacts,
                                      String requestedBy, Instant now) {
        return orders.request(subjectName, releaseDate, owner, reason, participants, observed, contacts, requestedBy, now);
    }

    public List<RolloutEvent> approve(String rolloutId, String approvedBy, Instant now) {
        return orders.approve(rolloutId, approvedBy, now);
    }

    public List<RolloutEvent> submitAck(String rolloutId, String participant, AckType type, String readerSchemaText,
                                        String justification, String submittedBy, List<Existing> writers, Instant now) {
        return orders.submitAck(rolloutId, participant, type, readerSchemaText, justification, submittedBy, writers, now);
    }

    public List<RolloutEvent> waive(String rolloutId, String participant, String waivedBy, String justification,
                                    Instant now) {
        return orders.waive(rolloutId, participant, waivedBy, justification, now);
    }

    public List<RolloutEvent> extend(String rolloutId, Instant newReleaseDate, String extendedBy, String reason,
                                     Instant now) {
        return orders.extend(rolloutId, newReleaseDate, extendedBy, reason, now);
    }

    public List<RolloutEvent> reportReleased(String rolloutId, String reportedBy, Instant now) {
        return orders.reportReleased(rolloutId, reportedBy, now);
    }

    public List<RolloutEvent> rollback(String rolloutId, String rolledBackBy, String reason, Instant now) {
        return orders.rollback(rolloutId, rolledBackBy, reason, now);
    }

    public List<RolloutEvent> complete(String rolloutId, String completedBy, Instant now) {
        return orders.complete(rolloutId, completedBy, now);
    }

    public List<RolloutEvent> cancel(String rolloutId, String cancelledBy, String reason, Instant now) {
        return orders.cancel(rolloutId, cancelledBy, reason, now);
    }

    // ---- observación y reloj ------------------------------------------------------------------

    public List<RolloutEvent> onAssessment(SchemaAssessment a, Instant now) {
        return observations.onAssessment(a, now);
    }

    public List<RolloutEvent> observeLineage(Map<String, Set<String>> groupsBySubject, Instant now) {
        return observations.observeLineage(groupsBySubject, now);
    }

    public List<RolloutEvent> observeWire(WireEvidence wire, Instant now) {
        return observations.observeWire(wire, now);
    }

    public List<RolloutEvent> observeMonitoring(Map<String, Map<String, GroupHealth>> healthByRollout, Instant now) {
        return observations.observeMonitoring(healthByRollout, now);
    }

    public List<RolloutEvent> tick(Instant now) {
        return clock.tick(now);
    }

    static long businessDaysBetween(Instant from, Instant to) {
        return RolloutOrders.businessDaysBetween(from, to);
    }
}
