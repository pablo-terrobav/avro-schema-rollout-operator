package io.github.pabloterrobav.avrorollout.operator;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ControllerConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaRolloutAck;
import io.github.pabloterrobav.avrorollout.rollout.RolloutEvents;
import io.github.pabloterrobav.avrorollout.rollout.RolloutOrder;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation.Step;
import io.github.pabloterrobav.avrorollout.rollout.RolloutRejectedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import platform.schemaecosystem.v1.rolloutevents.AckType;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;

/**
 * Un {@code SchemaRolloutAck} → la orden de ack, una sola vez por versión del recurso (clave: uid y generación). El
 * {@code status} dice lo que evaluó el coordinador: ACCEPTED o REJECTED con los motivos. Si el lector no valía, el
 * equipo cambia el recurso (nueva generación, nueva clave) y se evalúa otra vez.
 */
@ControllerConfiguration(name = "schemarolloutack")
public class AckReconciler implements Reconciler<SchemaRolloutAck> {

    private static final Logger LOG = LoggerFactory.getLogger(AckReconciler.class);
    private static final Set<String> FINAL = Set.of("ACCEPTED", "REJECTED", "INVALID", "CLOSED");

    private final Governances governances;

    public AckReconciler(Governances governances) {
        this.governances = governances;
    }

    @Override
    public UpdateControl<SchemaRolloutAck> reconcile(SchemaRolloutAck a, Context<SchemaRolloutAck> ctx) {
        var previous = a.getStatus();
        Long gen = a.getMetadata().getGeneration();
        if (previous != null && gen.equals(previous.observedGeneration) && FINAL.contains(previous.result)) {
            return UpdateControl.noUpdate();
        }
        var st = new SchemaRolloutAck.Status();
        st.observedGeneration = gen;
        var spec = a.getSpec();
        try {
            var ref = RolloutRefs.resolve(ctx.getClient(), governances, spec.rolloutRef, a.getMetadata().getNamespace());
            st.rolloutId = ref.rolloutId();
            String key = a.getMetadata().getUid() + "/" + gen;
            var order = new RolloutOrder.Ack(ref.rolloutId(), spec.participant, AckType.valueOf(spec.type),
                    reader(ctx, a), spec.justification, RolloutReconciler.by(a));
            String evaluated = RolloutEvents.eventId(ref.conn().cfg().cluster(), ref.rolloutId(),
                    RolloutEventType.CONSUMER_ACK_EVALUATED, spec.participant + "/" + key);
            Step step = RolloutReconciliation.forAck(ref.conn().snapshot().find(ref.rolloutId()), order, key, evaluated);
            switch (step) {
                case Step.Order o -> {
                    try {
                        var events = ref.conn().order(o.order(), o.key());
                        events.stream().filter(e -> e.getHeader().getEventType() == RolloutEventType.CONSUMER_ACK_EVALUATED)
                                .findFirst().ifPresent(e -> {
                                    var ev = e.getConsumerAckEvaluated();
                                    st.result = ev.getResult().name();
                                    st.reasons = List.copyOf(ev.getReasons());
                                });
                        LOG.info("{}/{}: ack {} → {}", a.getMetadata().getNamespace(), a.getMetadata().getName(),
                                spec.participant, st.result);
                    } catch (RolloutRejectedException e) {
                        st.result = "INVALID";
                        st.message = e.getMessage();
                    }
                }
                case Step.Recorded rec -> {
                    st.result = rec.outcome().accepted() ? "ACCEPTED" : "REJECTED";
                    st.reasons = rec.outcome().reasons();
                }
                case Step.Wait w -> {
                    st.result = "WAITING";
                    st.message = w.why();
                }
                case Step.Done d -> {
                    st.result = "CLOSED";
                    st.message = d.why();
                }
            }
        } catch (Governances.NotReady e) {
            st.result = "WAITING";
            st.message = e.getMessage();
        } catch (IllegalArgumentException e) {
            st.result = "INVALID";
            st.message = e.getMessage();
        }
        a.setStatus(st);
        var control = UpdateControl.patchStatus(a);
        return FINAL.contains(st.result) ? control : control.rescheduleAfter(Duration.ofSeconds(3));
    }

    /** El lector: en línea o de un {@code ConfigMap} del namespace del ack. */
    private static String reader(Context<SchemaRolloutAck> ctx, SchemaRolloutAck a) {
        var spec = a.getSpec();
        if (spec.reader != null) {
            return spec.reader;
        }
        if (spec.readerConfigMap == null) {
            return null;
        }
        ConfigMap cm = ctx.getClient().configMaps().inNamespace(a.getMetadata().getNamespace())
                .withName(spec.readerConfigMap.name).get();
        String text = cm == null || cm.getData() == null ? null : cm.getData().get(spec.readerConfigMap.key);
        if (text == null) {
            throw new Governances.NotReady("no está el lector: ConfigMap " + spec.readerConfigMap.name + ", clave "
                    + spec.readerConfigMap.key);
        }
        return text;
    }
}
