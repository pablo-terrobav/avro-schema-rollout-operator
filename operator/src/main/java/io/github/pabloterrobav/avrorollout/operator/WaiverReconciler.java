package io.github.pabloterrobav.avrorollout.operator;

import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ControllerConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import java.time.Duration;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaRolloutWaiver;
import io.github.pabloterrobav.avrorollout.rollout.RolloutOrder;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation;
import io.github.pabloterrobav.avrorollout.rollout.RolloutReconciliation.Step;
import io.github.pabloterrobav.avrorollout.rollout.RolloutRejectedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Un {@code SchemaRolloutWaiver} → la orden de dispensa, una vez (clave: uid y generación). */
@ControllerConfiguration(name = "schemarolloutwaiver")
public class WaiverReconciler implements Reconciler<SchemaRolloutWaiver> {

    private static final Logger LOG = LoggerFactory.getLogger(WaiverReconciler.class);
    private static final Set<String> FINAL = Set.of("APPLIED", "INVALID", "CLOSED");

    private final Governances governances;

    public WaiverReconciler(Governances governances) {
        this.governances = governances;
    }

    @Override
    public UpdateControl<SchemaRolloutWaiver> reconcile(SchemaRolloutWaiver w, Context<SchemaRolloutWaiver> ctx) {
        var previous = w.getStatus();
        Long gen = w.getMetadata().getGeneration();
        if (previous != null && gen.equals(previous.observedGeneration) && FINAL.contains(previous.result)) {
            return UpdateControl.noUpdate();
        }
        var st = new SchemaRolloutWaiver.Status();
        st.observedGeneration = gen;
        var spec = w.getSpec();
        try {
            var ref = RolloutRefs.resolve(ctx.getClient(), governances, spec.rolloutRef, w.getMetadata().getNamespace());
            st.rolloutId = ref.rolloutId();
            var order = new RolloutOrder.Waive(ref.rolloutId(), spec.participant, spec.justification,
                    RolloutReconciler.by(w));
            String key = w.getMetadata().getUid() + "/" + gen;
            switch (RolloutReconciliation.forWaiver(ref.conn().snapshot().find(ref.rolloutId()), order, key)) {
                case Step.Order o -> {
                    try {
                        ref.conn().order(o.order(), o.key());
                        st.result = "APPLIED";
                        LOG.info("{}/{}: dispensa de {} aplicada", w.getMetadata().getNamespace(),
                                w.getMetadata().getName(), spec.participant);
                    } catch (RolloutRejectedException e) {
                        st.result = "INVALID";
                        st.message = e.getMessage();
                    }
                }
                case Step.Done d -> {
                    st.result = d.why().startsWith("dispensa aplicada") ? "APPLIED" : "CLOSED";
                    st.message = d.why();
                }
                case Step.Wait wait -> {
                    st.result = "WAITING";
                    st.message = wait.why();
                }
                case Step.Recorded rec -> st.result = "APPLIED";
            }
        } catch (Governances.NotReady e) {
            st.result = "WAITING";
            st.message = e.getMessage();
        }
        w.setStatus(st);
        var control = UpdateControl.patchStatus(w);
        return FINAL.contains(st.result) ? control : control.rescheduleAfter(Duration.ofSeconds(3));
    }
}
