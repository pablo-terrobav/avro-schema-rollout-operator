package io.github.pabloterrobav.avrorollout.operator;

import io.javaoperatorsdk.operator.api.reconciler.Cleaner;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ControllerConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.DeleteControl;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaRollout;
import io.github.pabloterrobav.avrorollout.rollout.RolloutEvents;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation.Desired;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation.Step;
import io.github.pabloterrobav.avrorollout.rollout.RolloutRejectedException;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Un {@code SchemaRollout} → las órdenes que falten al coordinador, y su {@code status} como proyección de los eventos
 * (docs/diario/08 §4.6). La decisión es de {@link RolloutReconciliation} (pura); aquí solo está la E/S.
 *
 * <ul>
 *   <li>El {@code rolloutId} sale del recurso ({@code creationTimestamp}): reconciliar otra vez da el mismo.</li>
 *   <li>Una orden rechazada no cambia nada en Kafka: queda en {@code status.lastRejection} y en la condición
 *       {@code Accepted=False}, y se vuelve a intentar (algunas dejan de ser rechazadas: el lineage ve por fin a los
 *       consumidores, por ejemplo).</li>
 *   <li>Mientras no esté cerrado, se reconcilia cada pocos segundos: así el {@code status} sigue al coordinador (que
 *       anuncia, marca vencidos, libera por el wire…) sin que nadie toque el recurso.</li>
 *   <li>Borrarlo no lo cancela en silencio: el finalizer da una cancelación explícita (o espera, si ya se liberó).</li>
 * </ul>
 */
@ControllerConfiguration(name = "schemarollout")
public class RolloutReconciler implements Reconciler<SchemaRollout>, Cleaner<SchemaRollout> {

    private static final Logger LOG = LoggerFactory.getLogger(RolloutReconciler.class);
    private static final Duration ACTIVE = Duration.ofSeconds(3);
    private static final Duration AFTER_REJECTION = Duration.ofSeconds(15);

    private final Governances governances;

    public RolloutReconciler(Governances governances) {
        this.governances = governances;
    }

    @Override
    public UpdateControl<SchemaRollout> reconcile(SchemaRollout r, Context<SchemaRollout> ctx) {
        var previous = r.getStatus() != null ? r.getStatus() : new SchemaRollout.Status();
        var st = new SchemaRollout.Status();
        st.observedGeneration = r.getMetadata().getGeneration();
        st.conditions = previous.conditions;
        // Una orden rechazada se recuerda hasta que una se acepte o cambie el spec
        st.lastRejection = previous.observedGeneration != null
                && previous.observedGeneration.equals(st.observedGeneration) ? previous.lastRejection : null;
        Duration next = ACTIVE;
        try {
            var conn = governances.connect(ctx.getClient(), r.getSpec().governanceRef, r.getMetadata().getNamespace());
            Desired desired = desired(r, false);
            String requestKey = requestKey(r);
            String rolloutId = RolloutEvents.rolloutId(conn.cfg().cluster(), r.getSpec().subject, requestKey);
            Optional<RolloutState> state = conn.snapshot().find(rolloutId);
            Step step = RolloutReconciliation.forRollout(desired, state, requestKey, changeKey(r),
                    () -> observed(conn, r.getSpec().subject));
            if (step instanceof Step.Order o) {
                try {
                    conn.order(o.order(), o.key());
                    LOG.info("{}/{}: orden {} aceptada", r.getMetadata().getNamespace(), r.getMetadata().getName(),
                            o.order().getClass().getSimpleName());
                    st.lastRejection = null;
                    st.conditions = Conditions.set(st.conditions, "Accepted", true, "OrderAccepted",
                            o.order().getClass().getSimpleName(), st.observedGeneration);
                    state = conn.snapshot().find(rolloutId);
                    next = Duration.ofSeconds(1);
                } catch (RolloutRejectedException e) {
                    st.lastRejection = o.order().getClass().getSimpleName() + ": " + e.getMessage();
                    st.conditions = Conditions.set(st.conditions, "Accepted", false, "OrderRejected", e.getMessage(),
                            st.observedGeneration);
                    next = AFTER_REJECTION;
                }
                step = RolloutReconciliation.forRollout(desired, state, requestKey, changeKey(r), List::of);
            }
            project(st, state);
            st.message = switch (step) {
                case Step.Wait w -> w.why();
                case Step.Done d -> d.why();
                default -> null;
            };
            if (state.isPresent() && state.get().terminal()) {
                r.setStatus(st);
                return UpdateControl.patchStatus(r);
            }
        } catch (Governances.NotReady e) {
            st.phase = previous.phase;
            st.message = e.getMessage();
            next = Duration.ofSeconds(10);
        } catch (DateTimeParseException | IllegalArgumentException e) {
            st.phase = "INVALID";
            st.message = e.getMessage();
            r.setStatus(st);
            return UpdateControl.patchStatus(r);
        }
        r.setStatus(st);
        return UpdateControl.patchStatus(r).rescheduleAfter(next);
    }

    /** Borrar el recurso: cancelación explícita, o esperar si ya se liberó (se completa o se revierte). */
    @Override
    public DeleteControl cleanup(SchemaRollout r, Context<SchemaRollout> ctx) {
        try {
            var conn = governances.connect(ctx.getClient(), r.getSpec().governanceRef, r.getMetadata().getNamespace());
            String requestKey = requestKey(r);
            String rolloutId = RolloutEvents.rolloutId(conn.cfg().cluster(), r.getSpec().subject, requestKey);
            Step step = RolloutReconciliation.forRollout(desired(r, true), conn.snapshot().find(rolloutId),
                    requestKey, changeKey(r), List::of);
            switch (step) {
                case Step.Order o -> {
                    conn.order(o.order(), o.key());
                    LOG.info("{}/{}: borrado → rollout {} cancelado", r.getMetadata().getNamespace(),
                            r.getMetadata().getName(), rolloutId);
                    return DeleteControl.defaultDelete();
                }
                case Step.Wait w -> {
                    LOG.info("{}/{}: borrado pendiente: {}", r.getMetadata().getNamespace(), r.getMetadata().getName(),
                            w.why());
                    return DeleteControl.noFinalizerRemoval().rescheduleAfter(Duration.ofSeconds(5));
                }
                default -> {
                    return DeleteControl.defaultDelete();
                }
            }
        } catch (Governances.NotReady e) {
            // Sin gobierno no hay a quién cancelar: no se bloquea el borrado para siempre
            LOG.warn("{}/{}: se borra sin cancelar: {}", r.getMetadata().getNamespace(), r.getMetadata().getName(),
                    e.getMessage());
            return DeleteControl.defaultDelete();
        } catch (RolloutRejectedException e) {
            LOG.warn("{}/{}: la cancelación fue rechazada: {}", r.getMetadata().getNamespace(),
                    r.getMetadata().getName(), e.getMessage());
            return DeleteControl.noFinalizerRemoval().rescheduleAfter(Duration.ofSeconds(15));
        }
    }

    static Desired desired(SchemaRollout r, boolean deleting) {
        var s = r.getSpec();
        var p = s.participants;
        return new Desired(s.subject, Instant.parse(s.releaseDate), s.owner, s.reason,
                p != null && p.names != null ? List.copyOf(p.names) : List.of(),
                p != null && Boolean.TRUE.equals(p.auto),
                s.contacts != null ? List.copyOf(s.contacts) : List.of(), s.extensionReason,
                Boolean.TRUE.equals(s.released), s.rollback != null ? s.rollback.reason : null,
                s.cancel != null ? s.cancel.reason : null, deleting, by(r));
    }

    /** La clave de la petición: el {@code creationTimestamp} en milisegundos (da el {@code rolloutId}). */
    static String requestKey(SchemaRollout r) {
        return String.valueOf(Instant.parse(r.getMetadata().getCreationTimestamp()).toEpochMilli());
    }

    static String changeKey(SchemaRollout r) {
        return r.getMetadata().getUid() + "/" + r.getMetadata().getGeneration();
    }

    static String by(io.fabric8.kubernetes.api.model.HasMetadata r) {
        return "k8s:" + r.getMetadata().getNamespace() + "/" + r.getMetadata().getName();
    }

    private static List<String> observed(Governances.Connection conn, String subject) {
        Set<String> groups = Governances.kafka(conn.cfg().cluster(), () -> LineageProcess.groupsBySubject(conn.cfg()))
                .getOrDefault(subject, Set.of());
        return List.copyOf(new TreeSet<>(groups));
    }

    private static void project(SchemaRollout.Status st, Optional<RolloutState> state) {
        if (state.isEmpty()) {
            st.phase = st.lastRejection != null ? "REJECTED" : "PENDING";
            return;
        }
        RolloutState s = state.get();
        st.rolloutId = s.rolloutId();
        st.phase = s.status().name();
        st.announcedVersion = s.announcedVersion();
        st.releaseDate = s.releaseDate().toString();
        Map<String, String> ps = new LinkedHashMap<>();
        s.participants().forEach((k, v) -> ps.put(k, v.name()));
        st.participants = ps;
        st.pending = s.pending();
        st.violationAt = s.violationAt() != null ? s.violationAt().toString() : null;
        st.anomalies = s.anomalies().isEmpty() ? null : new LinkedHashMap<>(s.anomalies());
    }
}
