package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import io.github.pabloterrobav.avrorollout.runtime.topics.TopicsProcess;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import platform.schemaecosystem.v1.topicfacts.TopicFact;
import platform.schemaecosystem.v1.topicfacts.TopicFactType;

/**
 * El poller de topics contra un broker real: cada cambio del ciclo de vida de un tenant topic (alta, particiones,
 * config propia, baja) se publica una vez como {@code topicfacts}, y relanzar sin cambios no publica nada.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TopicsIT {

    static final String CLUSTER = "itt";
    static final String TOPIC = CLUSTER + ".sales.order.v1.nimbus";
    static ProcessConfig cfg;

    @BeforeAll
    static void setUp() {
        cfg = LabContainers.cluster(CLUSTER);
    }

    @Test
    @Order(1)
    void altaDeUnTenantTopic() {
        LabContainers.createTopic(TOPIC, 2);
        LabContainers.createTopic(CLUSTER + ".platform.otra.v1.cosa", 1); // dominio platform: no es de tenant

        TopicsProcess.run(cfg);

        List<TopicFact> facts = facts();
        assertEquals(List.of(TopicFactType.TOPIC_CREATED), types(facts));
        assertEquals(TOPIC, facts.get(0).getTopic());
        assertEquals(CLUSTER + ".sales.order.v1-value", facts.get(0).getSubjectName());
    }

    @Test
    @Order(2)
    void relanzarSinCambiosNoPublicaNada() {
        TopicsProcess.run(cfg);

        assertEquals(1, facts().size());
    }

    @Test
    @Order(3)
    void particionesConfigYBajaSePublicanUnaVezCadaUna() throws Exception {
        try (var admin = LabContainers.admin()) {
            admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(4))).all().get();
            var res = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC);
            admin.incrementalAlterConfigs(Map.of(res, List.of(new AlterConfigOp(
                    new ConfigEntry("retention.ms", "3600000"), AlterConfigOp.OpType.SET)))).all().get();
        }
        TopicsProcess.run(cfg);
        TopicsProcess.run(cfg);

        try (var admin = LabContainers.admin()) {
            admin.deleteTopics(List.of(TOPIC)).all().get();
        }
        TopicsProcess.run(cfg);
        TopicsProcess.run(cfg);

        assertEquals(List.of(TopicFactType.TOPIC_CREATED, TopicFactType.TOPIC_PARTITIONS_INCREASED,
                TopicFactType.TOPIC_CONFIG_CHANGED, TopicFactType.TOPIC_DELETED), types(facts()));
    }

    static List<TopicFact> facts() {
        return LabContainers.readAll(cfg, cfg.topicFactsTopic(), Clients::topicConsumer).stream()
                .sorted(java.util.Comparator.comparingLong(f -> f.getHeader().getOccurredAt().toEpochMilli()))
                .toList();
    }

    static List<TopicFactType> types(List<TopicFact> facts) {
        return facts.stream().map(f -> f.getHeader().getEventType()).toList();
    }
}
