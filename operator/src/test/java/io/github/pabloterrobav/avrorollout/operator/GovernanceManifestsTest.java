package io.github.pabloterrobav.avrorollout.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import io.github.pabloterrobav.avrorollout.operator.crd.Ref;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaGovernance;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaRollout;
import org.junit.jupiter.api.Test;

/** Lo que genera un SchemaGovernance (lo que en la fase 4a era infra/platform/bss, escrito a mano, en la fase 4a) y cómo se lee un SchemaRollout. */
class GovernanceManifestsTest {

    static SchemaGovernance bss(Map<String, String> settings) {
        var g = new SchemaGovernance();
        g.setMetadata(new ObjectMetaBuilder().withName("bss").withNamespace("bss").withUid("g-uid").build());
        var s = new SchemaGovernance.Spec();
        s.cluster = "bss";
        s.kafkaRef = "bss";
        s.schemaRegistryUrl = "http://schema-registry.bss.svc:8081";
        s.settings = settings;
        g.setSpec(s);
        return g;
    }

    @Test
    void laConfiguracionEsLaDeLaFase4a() {
        var cm = GovernanceManifests.configMap(bss(Map.of("rollout.minNoticeBusinessDays", "0")));
        String client = cm.getData().get("client.properties");
        String props = cm.getData().get("bss.properties");

        assertTrue(client.contains("bootstrap.servers=bss-kafka-bootstrap.bss.svc:9093"));
        assertTrue(client.contains("ssl.keystore.password=${dir:/certs/user:user.password}"), "sin contraseñas");
        assertTrue(props.contains("facts.topic=bss.platform.schemafacts.v1"));
        assertTrue(props.contains("rollout.minNoticeBusinessDays=0"), "los ajustes del spec");
        assertTrue(props.contains("loop.seconds=2"), "y los de por defecto");
        assertEquals("g-uid", cm.getMetadata().getOwnerReferences().get(0).getUid(), "se borra con el gobierno");
    }

    @Test
    void seisProcesosCadaUnoConSuIdentidad() {
        var ds = GovernanceManifests.deployments(bss(null), "h1");

        assertEquals(List.of("watcher", "assessor", "coordinator", "notifier", "lineage", "topics"),
                ds.stream().map(d -> d.getMetadata().getName()).toList());
        for (var d : ds) {
            var pod = d.getSpec().getTemplate().getSpec();
            String name = d.getMetadata().getName();
            assertEquals("avro-" + name, pod.getVolumes().stream().filter(v -> v.getName().equals("user-cert"))
                    .findFirst().orElseThrow().getSecret().getSecretName());
            assertEquals("/config/bss.properties", pod.getContainers().get(0).getArgs().get(1));
            assertEquals("Recreate", d.getSpec().getStrategy().getType());
            // «Ready» solo cuando el proceso se ha puesto al día: lo escribe en el fichero que mira la sonda (§7.9)
            var c = pod.getContainers().get(0);
            assertEquals(List.of("test", "-f", GovernanceManifests.READY_FILE),
                    c.getReadinessProbe().getExec().getCommand());
            assertTrue(c.getEnv().stream().anyMatch(e -> e.getName().equals("AVRO_READY_FILE")
                    && e.getValue().equals(GovernanceManifests.READY_FILE)));
        }
        var notifier = ds.get(3).getSpec().getTemplate().getSpec();
        assertTrue(notifier.getVolumes().stream().anyMatch(v -> v.getName().equals("outbox")));
    }

    @Test
    void siCambiaLaConfiguracionCambiaElHashYSeReinician() {
        String a = GovernanceManifests.hash(GovernanceManifests.configMap(bss(Map.of("loop.seconds", "2"))));
        String b = GovernanceManifests.hash(GovernanceManifests.configMap(bss(Map.of("loop.seconds", "5"))));
        assertNotEquals(a, b);
        assertEquals(a, GovernanceManifests.hash(GovernanceManifests.configMap(bss(Map.of("loop.seconds", "2")))));
    }

    @Test
    @SuppressWarnings("unchecked")
    void elOperadorSoloEscribeEnRolloutevents() {
        var user = GovernanceManifests.operatorUser(bss(null));
        var acls = (List<Map<String, Object>>) ((Map<String, Object>) ((Map<String, Object>) user
                .getAdditionalProperties().get("spec")).get("authorization")).get("acls");
        var writes = acls.stream().filter(a -> ((List<String>) a.get("operations")).contains("Write"))
                .map(a -> ((Map<String, Object>) a.get("resource")).get("name")).toList();
        assertEquals(List.of("bss.platform.rolloutevents.v1"), writes);
        assertEquals("avro-operator", user.getMetadata().getName());
    }

    @Test
    void losTopicsNoTienenPropietario() {
        var t = GovernanceManifests.topic(bss(null), "notifications");
        assertEquals("bss.platform.notifications.v1", t.getMetadata().getName());
        assertTrue(t.getMetadata().getOwnerReferences() == null || t.getMetadata().getOwnerReferences().isEmpty(),
                "borrar el gobierno no borra los hechos");
    }

    @Test
    void unSchemaRolloutSeLeeComoLoQuePide() {
        var r = new SchemaRollout();
        r.setMetadata(new ObjectMetaBuilder().withName("quitar-nota").withNamespace("equipo-sales").withUid("r-uid")
                .withGeneration(3L).withCreationTimestamp("2026-11-21T10:00:00Z").build());
        var s = new SchemaRollout.Spec();
        s.governanceRef = new Ref("bss", "bss");
        s.subject = "bss.sales.quote.v1-value";
        s.releaseDate = "2026-12-15T09:00:00Z";
        s.owner = "equipo-sales";
        s.reason = "quitar legacyNote";
        s.participants = new SchemaRollout.Participants();
        s.participants.auto = true;
        s.released = true;
        r.setSpec(s);

        var d = RolloutReconciler.desired(r, false);
        assertTrue(d.auto() && d.released() && d.participants().isEmpty());
        assertEquals(Instant.parse("2026-12-15T09:00:00Z"), d.releaseDate());
        assertEquals("k8s:equipo-sales/quitar-nota", d.by());
        assertEquals(String.valueOf(Instant.parse("2026-11-21T10:00:00Z").toEpochMilli()),
                RolloutReconciler.requestKey(r));
        assertEquals("r-uid/3", RolloutReconciler.changeKey(r));
    }
}
