package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.function.Predicate;
import io.github.pabloterrobav.avrorollout.runtime.assessor.AssessorProcess;
import io.github.pabloterrobav.avrorollout.runtime.coordinator.CoordinatorProcess;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import io.github.pabloterrobav.avrorollout.runtime.notifier.NotifierProcess;
import io.github.pabloterrobav.avrorollout.runtime.topics.TopicsProcess;
import io.github.pabloterrobav.avrorollout.runtime.watcher.WatcherProcess;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.lineagefacts.LineageFactType;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;

/**
 * Los seis procesos en vivo a la vez, como en Compose o en el cluster, y un rollout de punta a punta que solo se cierra
 * con ellos corriendo (docs/diario/08, fase 9, §9.4: C1): el lineage vincula los consumer groups, el coordinador anuncia,
 * el sampler del wire ve la liberación sin que nadie la comunique y la vigilancia, con el lag real de los groups, lo
 * completa sola. Es la demostración 2, comprobándose sola y sin Compose.
 */
class PlatformLiveIT {

    static final String CLUSTER = "itp";
    static final String SUBJECT = CLUSTER + ".sales.offer.v1-value";
    static final String TOPIC = CLUSTER + ".sales.offer.v1.nimbus";
    static final String V1 = """
            {"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"legacyNote","type":"string"}]}""";
    static final String V2 = """
            {"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"}]}""";

    @TempDir
    static Path tmp;

    static ProcessConfig cfg;
    static final List<Stop> stops = new ArrayList<>();
    static final List<Thread> threads = new ArrayList<>();

    @BeforeAll
    static void setUp() {
        ProcessConfig base = LabContainers.cluster(CLUSTER);
        Properties settings = new Properties(); // como config/compose/demo.properties, pero más deprisa
        settings.setProperty("loop.seconds", "1");
        settings.setProperty("rollout.minNoticeBusinessDays", "0");
        settings.setProperty("rollout.monitoringSeconds", "5");
        settings.setProperty("rollout.lagThreshold", "5");
        settings.setProperty("notify.outbox", tmp.resolve("outbox").toString());
        cfg = new ProcessConfig(base.cluster(), base.kafkaClient(), base.schemaRegistryUrl(), base.schemasTopic(),
                base.factsTopic(), new Settings(settings));

        start("watcher", stop -> WatcherProcess.run(cfg, stop));
        start("assessor", stop -> AssessorProcess.live(cfg, stop));
        start("lineage", stop -> Loop.every("lineage", cfg.settings(), stop, () -> LineageProcess.run(cfg)));
        start("topics", stop -> Loop.every("topics", cfg.settings(), stop, () -> TopicsProcess.run(cfg)));
        start("coordinator", stop -> Loop.every("coordinador", cfg.settings(), stop,
                () -> CoordinatorProcess.coordinate(cfg)));
        start("notifier", stop -> Loop.every("notificador", cfg.settings(), stop, () -> NotifierProcess.run(cfg)));
    }

    @AfterAll
    static void tearDown() throws InterruptedException {
        stops.forEach(Stop::request);
        for (Thread t : threads) {
            t.join(15_000);
            assertFalse(t.isAlive(), t.getName() + " no se ha parado en 15 s");
        }
    }

    @Test
    void unRolloutDePuntaAPuntaConLosSeisEnVivo() throws Exception {
        // Hoy: v1 en FORWARD, un productor y un consumidor al día
        LabContainers.createTopic(TOPIC, 2);
        LabContainers.setCompatibility(SUBJECT, "FORWARD");
        int idV1 = LabContainers.register(SUBJECT, V1);
        produce(idV1, 3);
        consumeAll("billing-app");
        awaitLineage("billing-app vinculado al subject", f -> f.getHeader().getEventType()
                == LineageFactType.CONSUMER_GROUP_ATTACHED && f.getConsumerGroupAttached().getGroup().equals("billing-app"));

        // El productor pide el rollout; los participantes los pone el lineage
        String release = Instant.now().plus(1, ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS).toString();
        String rolloutId = CoordinatorProcess.order(cfg, "request", new String[] {"subject=" + SUBJECT,
                "release=" + release, "owner=equipo-sales", "reason=quitar legacyNote", "auto=true", "by=ana"})
                .get(0).getRolloutId();

        // La v2 en su ventana BACKWARD: el Watcher, el assessor y el coordinador en vivo la anuncian
        LabContainers.setCompatibility(SUBJECT, "BACKWARD");
        LabContainers.register(SUBJECT, V2);
        LabContainers.setCompatibility(SUBJECT, "FORWARD");
        awaitRollout(rolloutId, RolloutEventType.ROLLOUT_ANNOUNCED);

        // billing-app confirma: READY
        CoordinatorProcess.order(cfg, "ack", new String[] {"id=" + rolloutId, "participant=billing-app",
                "type=declared", "by=billing-app"});
        awaitRollout(rolloutId, RolloutEventType.ROLLOUT_READY);

        // El productor libera escribiendo con la v2; nadie lo comunica: lo ve el sampler del wire
        int idV2 = LabContainers.register(SUBJECT, V2); // ya existe: devuelve su id
        produce(idV2, 2);
        RolloutEvent released = awaitRollout(rolloutId, RolloutEventType.ROLLOUT_RELEASED);
        assertEquals("wire-sampler", released.getRolloutReleased().getReportedBy(),
                "la liberación la detecta el wire: " + released);

        // El consumidor sigue al día: pasada la ventana (5 s) sin lag, la vigilancia lo completa
        consumeAll("billing-app");
        RolloutEvent completed = awaitRollout(rolloutId, RolloutEventType.ROLLOUT_COMPLETED);
        assertEquals("monitoring", completed.getRolloutCompleted().getCompletedBy(), "" + completed);
        assertEquals(2, completed.getRolloutCompleted().getVersion(), "" + completed);

        // Y el notificador en vivo ha avisado
        Path billing = tmp.resolve("outbox").resolve("billing-app.log");
        awaitTrue("el aviso de completado en el buzón de billing-app", () -> Files.exists(billing)
                && Files.readString(billing).contains("[Rollout] " + SUBJECT + ": completado"));
        assertTrue(Files.exists(tmp.resolve("outbox").resolve("equipo-sales.log")), "el productor recibe sus avisos");
    }

    // ---- ayudas --------------------------------------------------------------------------------------

    interface Body {
        void run(Stop stop);
    }

    static void start(String name, Body body) {
        Stop stop = Stop.manual();
        Thread t = new Thread(() -> body.run(stop), name + "-live");
        t.setDaemon(true);
        t.start();
        stops.add(stop);
        threads.add(t);
    }

    interface Check {
        boolean ok() throws Exception;
    }

    /** Espera hasta 90 s (la vigilancia, el wire y el anuncio van por ciclos de un segundo, más sus lecturas). */
    static void awaitTrue(String what, Check check) throws Exception {
        long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline) {
            if (check.ok()) {
                return;
            }
            Thread.sleep(500);
        }
        fail(what + ": no se cumplió en 90 s. Eventos del rollout: " + rolloutTypes());
    }

    static RolloutEvent awaitRollout(String rolloutId, RolloutEventType type) throws Exception {
        RolloutEvent[] found = {null};
        awaitTrue(type + " de " + rolloutId, () -> {
            found[0] = rolloutEvents().stream().filter(e -> rolloutId.equals(e.getRolloutId())
                    && e.getHeader().getEventType() == type).findFirst().orElse(null);
            return found[0] != null;
        });
        return found[0];
    }

    static void awaitLineage(String what, Predicate<LineageFact> p) throws Exception {
        awaitTrue(what, () -> LabContainers.readAll(cfg, cfg.lineageTopic(), Clients::lineageConsumer).stream()
                .filter(f -> SUBJECT.equals(f.getSubjectName())).anyMatch(p));
    }

    static List<RolloutEvent> rolloutEvents() {
        return LabContainers.readAll(cfg, cfg.rolloutEventsTopic(), Clients::rolloutConsumer);
    }

    static List<RolloutEventType> rolloutTypes() {
        return rolloutEvents().stream().map(e -> e.getHeader().getEventType()).toList();
    }

    /** Un productor de tenant: valores en formato Confluent (0x00 + schema id + datos); el sampler solo mira el id. */
    static void produce(int schemaId, int n) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", LabContainers.bootstrap());
        p.put("key.serializer", ByteArraySerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        try (var producer = new KafkaProducer<byte[], byte[]>(p)) {
            for (int i = 0; i < n; i++) {
                byte[] v = ByteBuffer.allocate(6).put((byte) 0).putInt(schemaId).put((byte) 2).array();
                producer.send(new ProducerRecord<>(TOPIC, v)).get();
            }
        }
    }

    /** Un consumidor de tenant con consumer group: lee hasta el final y confirma offsets (queda al día, lag 0). */
    static void consumeAll(String group) {
        Properties p = new Properties();
        p.put("bootstrap.servers", LabContainers.bootstrap());
        p.put("group.id", group);
        p.put("auto.offset.reset", "earliest");
        p.put("enable.auto.commit", "false");
        p.put("key.deserializer", ByteArrayDeserializer.class.getName());
        p.put("value.deserializer", ByteArrayDeserializer.class.getName());
        try (var consumer = new KafkaConsumer<byte[], byte[]>(p)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.currentTimeMillis() + 30_000;
            boolean caughtUp = false;
            while (!caughtUp && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofSeconds(1));
                var assigned = consumer.assignment();
                if (!assigned.isEmpty()) {
                    var end = consumer.endOffsets(assigned);
                    caughtUp = assigned.stream().allMatch(tp -> consumer.position(tp) >= end.get(tp));
                }
            }
            consumer.commitSync();
        }
    }
}
