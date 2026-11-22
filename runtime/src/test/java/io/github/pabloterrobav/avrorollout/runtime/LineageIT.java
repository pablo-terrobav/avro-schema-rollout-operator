package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import io.github.pabloterrobav.avrorollout.runtime.watcher.WatcherProcess;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.lineagefacts.LineageFactType;

/**
 * El lineage nativo contra un broker real: un consumer group con offsets, una ACL de escritura, un productor activo
 * ({@code describeProducers}) y un schema id en el wire se publican como {@code lineagefacts}; relanzar no duplica.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class LineageIT {

    static final String CLUSTER = "itl";
    static final String SUBJECT = CLUSTER + ".sales.order.v1-value";
    static final String TOPIC = CLUSTER + ".sales.order.v1.nimbus";
    static final String V1 = """
            {"type":"record","name":"Order","namespace":"sales","fields":[{"name":"id","type":"string"}]}""";
    static final String V2 = """
            {"type":"record","name":"Order","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"note","type":["null","string"],"default":null}]}""";

    static ProcessConfig cfg;
    static int idV1;
    static int idV2;

    @BeforeAll
    static void setUp() throws Exception {
        cfg = LabContainers.cluster(CLUSTER);
        LabContainers.createTopic(TOPIC, 1);
        LabContainers.setCompatibility(SUBJECT, "FORWARD");
        idV1 = LabContainers.register(SUBJECT, V1);   // existía antes de desplegar el Watcher
        WatcherProcess.publishOnce(cfg);                         // arranque en frío: foto
        idV2 = LabContainers.register(SUBJECT, V2);   // después: VERSION_REGISTERED
        WatcherProcess.publishOnce(cfg);
        try (var admin = LabContainers.admin()) {
            admin.createAcls(List.of(new AclBinding(new ResourcePattern(ResourceType.TOPIC, TOPIC, PatternType.LITERAL),
                    new AccessControlEntry("User:nimbus-app", "*", AclOperation.WRITE, AclPermissionType.ALLOW)))).all().get();
        }
        produce(idV1, idV2);
        consumeAndCommit("billing-app");
    }

    @Test
    @Order(1)
    void unaFotoDelClusterSePublicaComoLineage() {
        LineageProcess.run(cfg);

        List<LineageFact> facts = facts();
        assertTrue(facts.stream().anyMatch(f -> type(f) == LineageFactType.CONSUMER_GROUP_ATTACHED
                && f.getConsumerGroupAttached().getGroup().equals("billing-app")), "group con offsets: " + facts);
        assertTrue(facts.stream().anyMatch(f -> type(f) == LineageFactType.PRODUCER_EVIDENCE_OBSERVED
                && f.getProducerEvidenceObserved().getIdentity().equals("User:nimbus-app")), "ACL WRITE: " + facts);
        assertTrue(facts.stream().anyMatch(f -> type(f) == LineageFactType.PRODUCER_EVIDENCE_OBSERVED
                && f.getProducerEvidenceObserved().getMethod().name().equals("DESCRIBE_PRODUCERS")), "productor activo: " + facts);
        assertTrue(facts.stream().anyMatch(f -> type(f) == LineageFactType.SCHEMA_ID_FIRST_SEEN
                && f.getSchemaIdFirstSeen().getSchemaId() == idV2 && Integer.valueOf(2).equals(f.getSchemaIdFirstSeen().getVersion())),
                "v2 en el wire: " + facts);
    }

    @Test
    @Order(2)
    void relanzarSinCambiosNoPublicaNada() {
        int before = facts().size();

        LineageProcess.run(cfg);

        assertEquals(before, facts().size());
    }

    /** C-6 (docs/diario/07 §8.2): una versión que el Watcher solo conoce por la foto del arranque en frío se reconoce en el wire. */
    @Test
    @Order(3)
    void unaVersionAnteriorAlArranqueEnFrioTambienSeReconoceEnElWire() {
        assertTrue(facts().stream().anyMatch(f -> type(f) == LineageFactType.SCHEMA_ID_FIRST_SEEN
                && f.getSchemaIdFirstSeen().getSchemaId() == idV1
                && Integer.valueOf(1).equals(f.getSchemaIdFirstSeen().getVersion())),
                "v1 (registrada antes del Watcher, solo está en la foto STATE_OBSERVED) en el wire: " + facts());
    }

    // ---- ayudas --------------------------------------------------------------------------------------

    static LineageFactType type(LineageFact f) {
        return f.getHeader().getEventType();
    }

    static List<LineageFact> facts() {
        return LabContainers.readAll(cfg, cfg.lineageTopic(), Clients::lineageConsumer);
    }

    /** Un productor de tenant: valores en formato Confluent (0x00 + schema id + datos); el sampler solo mira el id. */
    static void produce(int... ids) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", LabContainers.bootstrap());
        p.put("key.serializer", ByteArraySerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        try (var producer = new KafkaProducer<byte[], byte[]>(p)) {
            for (int id : ids) {
                byte[] v = ByteBuffer.allocate(6).put((byte) 0).putInt(id).put((byte) 2).array();
                producer.send(new ProducerRecord<>(TOPIC, v)).get();
            }
        }
    }

    /** Un consumidor de tenant con consumer group: lee y confirma offsets. */
    static void consumeAndCommit(String group) {
        Properties p = new Properties();
        p.put("bootstrap.servers", LabContainers.bootstrap());
        p.put("group.id", group);
        p.put("auto.offset.reset", "earliest");
        p.put("enable.auto.commit", "false");
        p.put("key.deserializer", ByteArrayDeserializer.class.getName());
        p.put("value.deserializer", ByteArrayDeserializer.class.getName());
        try (var consumer = new KafkaConsumer<byte[], byte[]>(p)) {
            consumer.subscribe(List.of(TOPIC));
            int n = 0;
            long deadline = System.currentTimeMillis() + 30_000;
            while (n < 2 && System.currentTimeMillis() < deadline) {
                n += consumer.poll(Duration.ofSeconds(1)).count();
            }
            consumer.commitSync();
        }
    }
}
