package io.github.pabloterrobav.avrorollout.operator;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.github.pabloterrobav.avrorollout.operator.crd.Ref;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaRollout;

/** Lo que necesitan un ack y una dispensa de su {@code SchemaRollout}: su conexión y su {@code rolloutId}. */
record RolloutRefs(Governances.Connection conn, String rolloutId) {

    /** @throws Governances.NotReady si el rollout aún no existe o aún no tiene {@code rolloutId} */
    static RolloutRefs resolve(KubernetesClient k8s, Governances governances, Ref ref, String defaultNamespace) {
        String ns = ref.namespaceOr(defaultNamespace);
        SchemaRollout r = k8s.resources(SchemaRollout.class).inNamespace(ns).withName(ref.name).get();
        if (r == null) {
            throw new Governances.NotReady("no existe el SchemaRollout " + ns + "/" + ref.name);
        }
        if (r.getStatus() == null || r.getStatus().rolloutId == null) {
            throw new Governances.NotReady("el SchemaRollout " + ns + "/" + ref.name + " aún no tiene rollout en Kafka");
        }
        return new RolloutRefs(governances.connect(k8s, r.getSpec().governanceRef, ns), r.getStatus().rolloutId);
    }
}
