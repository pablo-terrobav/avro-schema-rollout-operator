package io.github.pabloterrobav.avrorollout.operator;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.operator.crd.SchemaGovernance;
import io.github.pabloterrobav.avrorollout.runtime.Readiness;
import io.github.pabloterrobav.avrorollout.runtime.setup.SetupProcess;

/**
 * Lo que genera un {@code SchemaGovernance} (docs/diario/08 §4.4 y §4.5): lo mismo que en la fase 4a estaba escrito a mano en
 * {@code infra/platform/bss/}. Funciones puras, sin cliente de Kubernetes: se prueban con tests unitarios.
 *
 * <ul>
 *   <li>Un {@code ConfigMap} con {@code client.properties} (las contraseñas, con el {@code DirectoryConfigProvider}) y
 *       {@code <cluster>.properties} (los ajustes del {@code spec}).</li>
 *   <li>Seis {@code Deployment}, uno por proceso, cada uno con el {@code Secret} de su {@code KafkaUser}.</li>
 *   <li>El {@code KafkaUser} del operador ({@value Governances#OPERATOR_USER}): lee los topics de plataforma y escribe
 *       las órdenes en {@code rolloutevents}.</li>
 *   <li>Los {@code KafkaTopic} de plataforma, solo si faltan, y <b>sin</b> propietario: borrar el
 *       {@code SchemaGovernance} no borra los hechos.</li>
 * </ul>
 */
public final class GovernanceManifests {

    public static final String CONFIG_MAP = "schema-platform-config";
    public static final String PART_OF = "schema-platform";
    public static final String DEFAULT_IMAGE = "avro-schema-rollout:dev";
    /** Donde cada proceso dice que está en vivo; lo mira la {@code readinessProbe} (docs/diario/08 §7.9). */
    public static final String READY_FILE = "/tmp/avro-ready";

    /** Proceso → modo del jar. */
    public static final Map<String, String> PROCESSES = linked(
            "watcher", "run", "assessor", "assess-live", "coordinator", "coordinate-live",
            "notifier", "notify-live", "lineage", "lineage-live", "topics", "topics-live");

    /** Los tiempos de las demostraciones, si el {@code spec} no dice otra cosa. */
    private static final Map<String, String> DEFAULT_SETTINGS = linked("loop.seconds", "2",
            "notify.outbox", "/outbox");

    private GovernanceManifests() {
    }

    public static String bootstrap(SchemaGovernance g) {
        int port = g.getSpec().listenerPort != null ? g.getSpec().listenerPort : 9093;
        return "%s-kafka-bootstrap.%s.svc:%d".formatted(g.getSpec().kafkaRef, g.getMetadata().getNamespace(), port);
    }

    public static String propertiesFile(SchemaGovernance g) {
        return g.getSpec().cluster + ".properties";
    }

    public static ConfigMap configMap(SchemaGovernance g) {
        var s = g.getSpec();
        String client = String.join("\n",
                "bootstrap.servers=" + bootstrap(g),
                "security.protocol=SSL",
                "config.providers=dir",
                "config.providers.dir.class=org.apache.kafka.common.config.provider.DirectoryConfigProvider",
                "ssl.truststore.type=PKCS12",
                "ssl.truststore.location=/certs/ca/ca.p12",
                "ssl.truststore.password=${dir:/certs/ca:ca.password}",
                "ssl.keystore.type=PKCS12",
                "ssl.keystore.location=/certs/user/user.p12",
                "ssl.keystore.password=${dir:/certs/user:user.password}") + "\n";
        Map<String, String> settings = new TreeMap<>(DEFAULT_SETTINGS);
        if (s.settings != null) {
            settings.putAll(s.settings);
        }
        StringBuilder props = new StringBuilder("# Generado por el operador desde el SchemaGovernance "
                + g.getMetadata().getName() + "\n");
        props.append("cluster=").append(s.cluster).append('\n')
                .append("kafka.client.properties=client.properties\n")
                .append("schema.registry.url=").append(s.schemaRegistryUrl).append('\n')
                .append("schemas.topic=_schemas\n")
                .append("facts.topic=").append(SetupProcess.topic(s.cluster, "schemafacts")).append('\n');
        settings.forEach((k, v) -> props.append(k).append('=').append(v).append('\n'));
        return new ConfigMapBuilder()
                .withNewMetadata().withName(CONFIG_MAP).withNamespace(g.getMetadata().getNamespace())
                .withLabels(Map.of("app.kubernetes.io/part-of", PART_OF)).withOwnerReferences(owner(g)).endMetadata()
                .withData(linked("client.properties", client, propertiesFile(g), props.toString()))
                .build();
    }

    /** Los seis procesos. {@code configHash} va en el pod: si cambia la configuración, se reinician. */
    public static List<Deployment> deployments(SchemaGovernance g, String configHash) {
        String image = g.getSpec().image != null ? g.getSpec().image : DEFAULT_IMAGE;
        return PROCESSES.entrySet().stream().map(p -> deployment(g, p.getKey(), p.getValue(), image, configHash))
                .toList();
    }

    private static Deployment deployment(SchemaGovernance g, String name, String mode, String image, String hash) {
        Map<String, String> labels = linked("app.kubernetes.io/name", name, "app.kubernetes.io/part-of", PART_OF,
                "app.kubernetes.io/managed-by", "avro-rollout-operator");
        boolean notifier = name.equals("notifier");
        var b = new DeploymentBuilder()
                .withNewMetadata().withName(name).withNamespace(g.getMetadata().getNamespace()).withLabels(labels)
                .withOwnerReferences(owner(g)).endMetadata()
                .withNewSpec().withReplicas(1).withNewStrategy().withType("Recreate").endStrategy()
                .withNewSelector().withMatchLabels(Map.of("app.kubernetes.io/name", name)).endSelector()
                .withNewTemplate()
                .withNewMetadata().withLabels(labels).withAnnotations(Map.of("avrorollout.pablo-terrobav.github.io/config-hash", hash))
                .endMetadata()
                .withNewSpec()
                .addNewContainer().withName(name).withImage(image).withImagePullPolicy("IfNotPresent")
                .withArgs(mode, "/config/" + propertiesFile(g))
                // «En vivo» = el proceso se puso al día al arrancar (Readiness): lo que cuenta el 6/6 del status
                .addNewEnv().withName(Readiness.ENV).withValue(READY_FILE).endEnv()
                .withNewReadinessProbe().withNewExec().withCommand("test", "-f", READY_FILE).endExec()
                .withPeriodSeconds(3).withFailureThreshold(1).endReadinessProbe()
                .addNewVolumeMount().withName("config").withMountPath("/config").withReadOnly(true).endVolumeMount()
                .addNewVolumeMount().withName("cluster-ca").withMountPath("/certs/ca").withReadOnly(true).endVolumeMount()
                .addNewVolumeMount().withName("user-cert").withMountPath("/certs/user").withReadOnly(true).endVolumeMount()
                .withNewResources()
                .withRequests(Map.of("memory", new Quantity("192Mi"), "cpu", new Quantity("20m")))
                .withLimits(Map.of("memory", new Quantity("384Mi"), "cpu", new Quantity("1")))
                .endResources()
                .endContainer()
                .addNewVolume().withName("config").withNewConfigMap().withName(CONFIG_MAP).endConfigMap().endVolume()
                .addNewVolume().withName("cluster-ca").withNewSecret()
                .withSecretName(g.getSpec().kafkaRef + "-cluster-ca-cert").endSecret().endVolume()
                .addNewVolume().withName("user-cert").withNewSecret().withSecretName("avro-" + name).endSecret().endVolume()
                .endSpec().endTemplate().endSpec();
        Deployment d = b.build();
        if (notifier) {
            var pod = d.getSpec().getTemplate().getSpec();
            pod.getContainers().get(0).getVolumeMounts().add(new io.fabric8.kubernetes.api.model.VolumeMountBuilder()
                    .withName("outbox").withMountPath("/outbox").build());
            pod.getVolumes().add(new io.fabric8.kubernetes.api.model.VolumeBuilder().withName("outbox")
                    .withNewEmptyDir().endEmptyDir().build());
        }
        return d;
    }

    /** La identidad del operador: lee los topics de plataforma y solo escribe órdenes aceptadas en rolloutevents. */
    public static GenericKubernetesResource operatorUser(SchemaGovernance g) {
        String c = g.getSpec().cluster;
        List<Map<String, Object>> acls = List.of(
                acl("topic", c + ".platform.", "prefix", List.of("Describe", "DescribeConfigs", "Read")),
                acl("topic", c + ".platform.rolloutevents.v1", "literal", List.of("Write")),
                acl("group", "*", "literal", List.of("Describe")));
        return new GenericKubernetesResourceBuilder().withApiVersion("kafka.strimzi.io/v1beta2").withKind("KafkaUser")
                .withNewMetadata().withName(Governances.OPERATOR_USER).withNamespace(g.getMetadata().getNamespace())
                .withLabels(linked("strimzi.io/cluster", g.getSpec().kafkaRef, "app.kubernetes.io/part-of", PART_OF))
                .withOwnerReferences(owner(g)).endMetadata()
                .addToAdditionalProperties("spec", Map.of(
                        "authentication", Map.of("type", "tls"),
                        "authorization", Map.of("type", "simple", "acls", acls)))
                .build();
    }

    /** Un topic de plataforma, como los de {@code infra/clusters/<cluster>/topics/}. */
    public static GenericKubernetesResource topic(SchemaGovernance g, String family) {
        String name = g.getSpec().cluster + ".platform." + family + ".v1";
        String retention = family.equals("notifications") ? "7776000000" : "-1";
        return new GenericKubernetesResourceBuilder().withApiVersion("kafka.strimzi.io/v1beta2").withKind("KafkaTopic")
                .withNewMetadata().withName(name).withNamespace(g.getMetadata().getNamespace())
                .withLabels(linked("strimzi.io/cluster", g.getSpec().kafkaRef, "app.kubernetes.io/part-of", PART_OF))
                .endMetadata()
                .addToAdditionalProperties("spec", Map.of("partitions", 3, "replicas", 1,
                        "config", Map.of("cleanup.policy", "delete", "retention.ms", retention)))
                .build();
    }

    public static String hash(ConfigMap cm) {
        try {
            var md = MessageDigest.getInstance("SHA-256");
            new TreeMap<>(cm.getData()).forEach((k, v) -> {
                md.update(k.getBytes(StandardCharsets.UTF_8));
                md.update(v.getBytes(StandardCharsets.UTF_8));
            });
            return HexFormat.of().formatHex(md.digest()).substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static OwnerReference owner(SchemaGovernance g) {
        return new OwnerReferenceBuilder().withApiVersion(g.getApiVersion()).withKind(g.getKind())
                .withName(g.getMetadata().getName()).withUid(g.getMetadata().getUid())
                .withController(true).withBlockOwnerDeletion(true).build();
    }

    private static Map<String, Object> acl(String type, String name, String pattern, List<String> operations) {
        return Map.of("resource", Map.of("type", type, "name", name, "patternType", pattern),
                "operations", operations);
    }

    private static Map<String, String> linked(String... kv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }
}
