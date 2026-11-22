package io.github.pabloterrobav.avrorollout.operator;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ControllerConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaGovernance;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.setup.SetupProcess;

/**
 * Un {@code SchemaGovernance} → la plataforma de su cluster (docs/diario/08 §4.5): configuración, los seis procesos, la
 * identidad del operador, los topics que falten y los contratos. Todo idempotente (server-side apply y registro
 * idempotente en el SR); se repite cada minuto, así que lo que se borre a mano vuelve.
 */
@ControllerConfiguration(name = "schemagovernance")
public class GovernanceReconciler implements Reconciler<SchemaGovernance> {

    static final String FIELD_MANAGER = "avro-rollout-operator";
    private static final String STRIMZI = "kafka.strimzi.io/v1beta2";

    private final Path contracts;

    public GovernanceReconciler(Path contracts) {
        this.contracts = contracts;
    }

    @Override
    public UpdateControl<SchemaGovernance> reconcile(SchemaGovernance g, Context<SchemaGovernance> ctx) {
        KubernetesClient k8s = ctx.getClient();
        String ns = g.getMetadata().getNamespace();
        var st = new SchemaGovernance.Status();
        st.observedGeneration = g.getMetadata().getGeneration();
        st.conditions = g.getStatus() != null ? g.getStatus().conditions : null;
        boolean ready = false;
        try {
            var cm = GovernanceManifests.configMap(g);
            apply(k8s, cm);
            String hash = GovernanceManifests.hash(cm);
            for (Deployment d : GovernanceManifests.deployments(g, hash)) {
                apply(k8s, d);
            }
            var user = GovernanceManifests.operatorUser(g);
            k8s.genericKubernetesResources(STRIMZI, "KafkaUser").inNamespace(ns).resource(user)
                    .fieldManager(FIELD_MANAGER).forceConflicts().serverSideApply();
            for (String f : SetupProcess.FAMILIES) {
                var topics = k8s.genericKubernetesResources(STRIMZI, "KafkaTopic").inNamespace(ns);
                var t = GovernanceManifests.topic(g, f);
                if (topics.withName(t.getMetadata().getName()).get() == null) {
                    topics.resource(t).create();
                }
            }
            // Para registrar contratos solo hace falta el SR
            var srOnly = new ProcessConfig(g.getSpec().cluster, new Properties(), g.getSpec().schemaRegistryUrl,
                    "_schemas", SetupProcess.topic(g.getSpec().cluster, "schemafacts"));
            st.contracts = SetupProcess.registerContracts(srOnly, contracts);
            Map<String, String> comps = new LinkedHashMap<>();
            int ok = 0;
            for (String name : GovernanceManifests.PROCESSES.keySet()) {
                Deployment d = k8s.apps().deployments().inNamespace(ns).withName(name).get();
                int r = d == null || d.getStatus() == null || d.getStatus().getReadyReplicas() == null ? 0
                        : d.getStatus().getReadyReplicas();
                comps.put(name, r + "/1");
                ok += r >= 1 ? 1 : 0;
            }
            st.components = comps;
            st.componentsReady = ok + "/" + comps.size();
            ready = ok == comps.size();
            st.phase = ready ? "Ready" : "Progressing";
            st.message = ready ? "los seis procesos en marcha y los contratos registrados"
                    : "esperando a los procesos (" + st.componentsReady + ")";
        } catch (RuntimeException e) {
            st.phase = "Error";
            st.message = e.getMessage();
        }
        st.conditions = Conditions.set(st.conditions, "Ready", ready, st.phase, st.message, st.observedGeneration);
        g.setStatus(st);
        return UpdateControl.patchStatus(g).rescheduleAfter(ready ? Duration.ofSeconds(60) : Duration.ofSeconds(5));
    }

    private static void apply(KubernetesClient k8s, HasMetadata r) {
        k8s.resource(r).fieldManager(FIELD_MANAGER).forceConflicts().serverSideApply();
    }
}
