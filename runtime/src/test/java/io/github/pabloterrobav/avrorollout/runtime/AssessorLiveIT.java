package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import io.github.pabloterrobav.avrorollout.runtime.assessor.AssessorProcess;
import io.github.pabloterrobav.avrorollout.runtime.coordinator.CoordinatorProcess;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import io.github.pabloterrobav.avrorollout.runtime.watcher.WatcherProcess;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.InUseBasis;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/**
 * El assessor en vivo (docs/diario/08, fase 9, §9.4: A1-A6). Un assessor {@code assess-live} corre en un hilo durante
 * toda la clase; el Watcher, el lineage y el coordinador se lanzan en modo «una vez» para darle hechos nuevos. Al
 * final, el modo lote sobre los mismos hechos tiene que publicar lo mismo (el determinismo de §8.9), salvo en la
 * ventana del riesgo conocido, que A6 deja escrita.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AssessorLiveIT {

    static final String CLUSTER = "itav";
    static final String NOTE = CLUSTER + ".sales.note.v1-value";
    static final String QUOTE = CLUSTER + ".sales.quote.v1-value";
    static final String ORDER = CLUSTER + ".sales.order.v1-value";
    static final String ORDER_TOPIC = CLUSTER + ".sales.order.v1.nimbus";
    static final String TICKET = CLUSTER + ".sales.ticket.v1-value";
    static final String TICKET_TOPIC = CLUSTER + ".sales.ticket.v1.nimbus";

    static final String ID_ONLY = """
            {"type":"record","name":"R","namespace":"sales","fields":[{"name":"id","type":"string"}]}""";
    static final String WITH_LEGACY = """
            {"type":"record","name":"R","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"legacy","type":"string"}]}""";
    static final String WITH_NOTE = """
            {"type":"record","name":"R","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"note","type":["null","string"],"default":null}]}""";
    static final String WITH_CHANNEL = """
            {"type":"record","name":"R","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"note","type":["null","string"],"default":null},
             {"name":"channel","type":["null","string"],"default":null}]}""";

    static ProcessConfig cfg;
    static Live live;
    /** Lo publicado en vivo hasta A4, para compararlo con el lote. */
    static Map<String, SchemaAssessment> publishedLive;

    /** Un assessor en vivo en su hilo, con su señal de parada. */
    record Live(Stop stop, Thread thread) {
        static Live start() {
            Stop stop = Stop.manual();
            Thread t = new Thread(() -> AssessorProcess.live(cfg, stop), "assessor-live");
            t.setDaemon(true);
            t.start();
            return new Live(stop, t);
        }

        void stopAndWait() throws InterruptedException {
            stop.request();
            thread.join(15_000);
            assertFalse(thread.isAlive(), "el assessor en vivo no se ha parado en 15 s");
        }
    }

    @BeforeAll
    static void setUp() {
        System.setProperty("rollout.minNoticeBusinessDays", "0");
        cfg = LabContainers.cluster(CLUSTER);
        live = Live.start();
    }

    @AfterAll
    static void tearDown() throws InterruptedException {
        System.clearProperty("rollout.minNoticeBusinessDays");
        if (live != null) {
            live.stopAndWait();
        }
    }

    /** A1: una versión registrada con el assessor ya en vivo se clasifica, con vsInUse y el observedAt del hecho. */
    @Test
    @Order(1)
    void unaVersionNuevaSeClasificaEnVivo() {
        LabContainers.setCompatibility(NOTE, "FORWARD");
        LabContainers.register(NOTE, ID_ONLY);
        WatcherProcess.publishOnce(cfg); // arranque en frío del Watcher: la v1 llega en la foto (STATE_OBSERVED)
        LabContainers.register(NOTE, WITH_NOTE);
        WatcherProcess.publishOnce(cfg); // la v2, como VERSION_REGISTERED

        SchemaAssessment v2 = await("la v2 de " + NOTE + " clasificada", classified(NOTE, 2)).get(0);
        var c = v2.getSchemaChangeClassified();
        assertNotNull(c.getVsInUse(), "vsInUse: " + c);
        assertEquals("FULL", c.getVsInUse().getChangeClass().name(), "" + c.getVsInUse());
        SchemaFact fact = schemaFacts().stream().filter(f -> NOTE.equals(f.getSubjectName())
                && f.getVersionRegistered() != null && f.getVersionRegistered().getVersion() == 2).findFirst().orElseThrow();
        assertEquals(fact.getHeader().getObservedAt(), v2.getHeader().getObservedAt(),
                "el observedAt de la evaluación es el del hecho juzgado (§8.15, opción b)");
    }

    /** A2: C-2 en vivo. El rollout se completa con el assessor corriendo; la v3 inocente ya no se compara con la v1. */
    @Test
    @Order(2)
    void trasUnRolloutCompletadoLaBaseEsSuVersion() {
        LabContainers.setCompatibility(QUOTE, "FORWARD");
        LabContainers.register(QUOTE, WITH_LEGACY);
        WatcherProcess.publishOnce(cfg);
        String release = Instant.now().plus(30, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS).toString();
        String rolloutId = CoordinatorProcess.order(cfg, "request", new String[] {"subject=" + QUOTE,
                "release=" + release, "owner=equipo-sales", "reason=quitar legacy", "participants=billing-app",
                "by=ana"}).get(0).getRolloutId();

        LabContainers.setCompatibility(QUOTE, "BACKWARD");
        LabContainers.register(QUOTE, ID_ONLY);
        LabContainers.setCompatibility(QUOTE, "FORWARD");
        WatcherProcess.publishOnce(cfg);
        await("la v2 de " + QUOTE + " clasificada", classified(QUOTE, 2));
        await("la ventana BACKWARD de " + QUOTE + " cerrada",
                a -> QUOTE.equals(a.getSubjectName()) && type(a) == AssessmentType.COMPAT_WINDOW_CLOSED);

        CoordinatorProcess.coordinate(cfg);
        String[] id = {"id=" + rolloutId, "by=ana"};
        CoordinatorProcess.order(cfg, "ack", new String[] {"id=" + rolloutId, "participant=billing-app",
                "type=declared", "by=billing-app"});
        CoordinatorProcess.order(cfg, "released", id);
        CoordinatorProcess.order(cfg, "complete", id);
        RolloutEvent completed = rolloutEvents().stream()
                .filter(e -> e.getHeader().getEventType() == RolloutEventType.ROLLOUT_COMPLETED
                        && rolloutId.equals(e.getRolloutId())).findFirst()
                .orElseThrow(() -> new AssertionError("sin ROLLOUT_COMPLETED: " + rolloutEvents()));
        assertEquals(2, completed.getRolloutCompleted().getVersion(), "" + completed);

        LabContainers.register(QUOTE, WITH_NOTE); // la v3: solo añade un campo opcional
        WatcherProcess.publishOnce(cfg);
        var v3 = await("la v3 de " + QUOTE + " clasificada", classified(QUOTE, 3)).get(0).getSchemaChangeClassified();
        var readers = v3.getVsInUse().getReaders();
        assertEquals(InUseBasis.COMPLETED_ROLLOUT, readers.getBasis(), "" + v3.getVsInUse());
        assertEquals(rolloutId, readers.getRolloutId(), "" + v3.getVsInUse());
        assertEquals(2, readers.getFromVersion(), "" + v3.getVsInUse());
        assertEquals("BACKWARD_ONLY", v3.getVsLive().getChangeClass().name(), "vsLive sigue comparando con la v1");
        assertNone("UNANNOUNCED_BACKWARD_CHANGE en la v3 de " + QUOTE,
                a -> QUOTE.equals(a.getSubjectName()) && a.getPolicyViolation() != null
                        && a.getPolicyViolation().getRuleId().equals("UNANNOUNCED_BACKWARD_CHANGE")
                        && a.getPolicyViolation().getVersion() != null && a.getPolicyViolation().getVersion() == 3);
    }

    /** A3: un hecho del wire que llega con el assessor corriendo mueve el suelo y se juzga. */
    @Test
    @Order(3)
    void unHechoDelWireSeJuzgaEnVivo() throws Exception {
        LabContainers.createTopic(ORDER_TOPIC, 1);
        LabContainers.setCompatibility(ORDER, "FORWARD");
        int idV1 = LabContainers.register(ORDER, ID_ONLY);
        WatcherProcess.publishOnce(cfg);
        await("la v1 de " + ORDER + " clasificada", classified(ORDER, 1));

        produce(ORDER_TOPIC, idV1);
        LineageProcess.run(cfg);

        var floor = await("el primer suelo de " + ORDER, a -> ORDER.equals(a.getSubjectName())
                && type(a) == AssessmentType.SUBJECT_FLOOR_CHANGED).get(0).getSubjectFloorChanged();
        assertEquals(1, floor.getNewFloor(), "" + floor);
        assertEquals("FIRST_OBSERVATION", floor.getReason().toString(), "" + floor);
    }

    /** A4: lo publicado en vivo es exactamente lo que publica el modo lote sobre los mismos hechos. */
    @Test
    @Order(4)
    void vivoYLoteDanLoMismo() throws Exception {
        live.stopAndWait();
        live = null;
        publishedLive = byEventId(assessments());

        emptyAssessments();
        AssessorProcess.run(cfg);
        Map<String, SchemaAssessment> batch = byEventId(assessments());

        assertSame(publishedLive, batch, null);
    }

    /** A5: parar y volver a arrancar no duplica nada, y lo nuevo se publica una vez. */
    @Test
    @Order(5)
    void reanudarNoDuplica() throws Exception {
        int before = assessments().size();
        live = Live.start();
        LabContainers.register(NOTE, WITH_CHANNEL);
        WatcherProcess.publishOnce(cfg);
        await("la v3 de " + NOTE + " clasificada tras reanudar", classified(NOTE, 3));
        live.stopAndWait();

        List<SchemaAssessment> after = assessments();
        assertEquals(after.size(), byEventId(after).size(), "sin eventIds repetidos");
        assertEquals(1, after.stream().filter(classified(NOTE, 3)).count());
        assertEquals(before + 1, after.size(), "solo la clasificación de la v3 es nueva: "
                + summary(after.subList(before, after.size())));

        live = Live.start(); // se queda en vivo para A6
    }

    /**
     * A6, caracterización (§9.7, decisión 2): la ventana del riesgo conocido. Un mensaje con la v1 está en el topic
     * antes de registrar la v2, pero el lineage aún no lo ha visto cuando se clasifica la v2. En vivo, la mitad de los
     * datos de la v2 no tiene suelo del wire; el lote, que carga todo el wire antes, sí. Este test deja escrito lo que
     * pasa hoy: si un día cambia, falla y hay que mirarlo (y actualizar el diario).
     */
    @Test
    @Order(6)
    void laVentanaDelRiesgoConocido() throws Exception {
        LabContainers.createTopic(TICKET_TOPIC, 1);
        LabContainers.setCompatibility(TICKET, "FORWARD");
        int idV1 = LabContainers.register(TICKET, ID_ONLY);
        WatcherProcess.publishOnce(cfg);
        await("la v1 de " + TICKET + " clasificada", classified(TICKET, 1));
        produce(TICKET_TOPIC, idV1); // en el wire antes de que exista la v2
        Thread.sleep(50);

        LabContainers.register(TICKET, WITH_NOTE);
        WatcherProcess.publishOnce(cfg);
        var inLive = await("la v2 de " + TICKET + " clasificada", classified(TICKET, 2)).get(0);
        LineageProcess.run(cfg); // el sampler ve ahora el mensaje con la v1, con su timestamp de antes
        await("el primer suelo de " + TICKET, a -> TICKET.equals(a.getSubjectName())
                && type(a) == AssessmentType.SUBJECT_FLOOR_CHANGED);
        live.stopAndWait();
        live = null;

        emptyAssessments();
        AssessorProcess.run(cfg);
        var inBatch = assessments().stream().filter(classified(TICKET, 2)).findFirst().orElseThrow();

        var liveData = inLive.getSchemaChangeClassified().getVsInUse().getData();
        var batchData = inBatch.getSchemaChangeClassified().getVsInUse().getData();
        System.out.println("A6 en vivo: " + liveData + "\nA6 en lote: " + batchData);
        assertEquals(InUseBasis.ALL_LIVE, liveData.getBasis(), "en vivo, sin el wire de su instante: " + liveData);
        assertEquals(InUseBasis.WIRE_FLOOR, batchData.getBasis(), "en lote, con todo el wire: " + batchData);
        assertEquals(inLive.getHeader().getEventId(), inBatch.getHeader().getEventId(), "el mismo eventId");
        assertEquals(inLive.getSchemaChangeClassified().getVsInUse().getChangeClass(),
                inBatch.getSchemaChangeClassified().getVsInUse().getChangeClass(), "aquí no cambia la clase");
    }

    // ---- ayudas --------------------------------------------------------------------------------------

    static AssessmentType type(SchemaAssessment a) {
        return a.getHeader().getEventType();
    }

    static Predicate<SchemaAssessment> classified(String subject, int version) {
        return a -> subject.equals(a.getSubjectName()) && a.getSchemaChangeClassified() != null
                && a.getSchemaChangeClassified().getVersion() == version;
    }

    /** Espera (hasta 30 s) a que el assessor publique algo que cumpla {@code p}; devuelve lo que lo cumple. */
    static List<SchemaAssessment> await(String what, Predicate<SchemaAssessment> p) {
        long deadline = System.currentTimeMillis() + 30_000;
        List<SchemaAssessment> all;
        do {
            all = assessments();
            List<SchemaAssessment> match = all.stream().filter(p).toList();
            if (!match.isEmpty()) {
                return match;
            }
            pause(500);
        } while (System.currentTimeMillis() < deadline);
        return fail(what + ": no apareció en 30 s. Publicadas: " + summary(all));
    }

    /** Nada cumple {@code p} tras 3 s más (se usa después de ver el evento que se publica a la vez). */
    static void assertNone(String what, Predicate<SchemaAssessment> p) {
        pause(3_000);
        List<SchemaAssessment> match = assessments().stream().filter(p).toList();
        assertTrue(match.isEmpty(), "no debería haber " + what + ": " + summary(match));
    }

    static void assertSame(Map<String, SchemaAssessment> live, Map<String, SchemaAssessment> batch, String subject) {
        Map<String, String> diffs = new LinkedHashMap<>();
        live.forEach((id, a) -> {
            if (!batch.containsKey(id)) {
                diffs.put(id, "solo en vivo: " + a);
            } else if (!a.equals(batch.get(id))) {
                diffs.put(id, "distinto:\n  vivo: " + a + "\n  lote: " + batch.get(id));
            }
        });
        batch.forEach((id, a) -> {
            if (!live.containsKey(id)) {
                diffs.put(id, "solo en lote: " + a);
            }
        });
        assertTrue(diffs.isEmpty(), diffs.size() + " diferencias entre vivo (" + live.size() + ") y lote ("
                + batch.size() + "):\n" + String.join("\n", diffs.values()));
    }

    static Map<String, SchemaAssessment> byEventId(List<SchemaAssessment> all) {
        Map<String, SchemaAssessment> out = new HashMap<>();
        all.forEach(a -> out.put(a.getHeader().getEventId(), a));
        return out;
    }

    static String summary(List<SchemaAssessment> all) {
        return all.stream().map(a -> type(a) + " " + a.getSubjectName()
                + (a.getSchemaChangeClassified() != null ? " v" + a.getSchemaChangeClassified().getVersion() : "")
                + (a.getPolicyViolation() != null ? " " + a.getPolicyViolation().getRuleId() : ""))
                .collect(Collectors.joining(", ", "[", "]"));
    }

    static List<SchemaAssessment> assessments() {
        return LabContainers.readAll(cfg, cfg.assessmentsTopic(), Clients::assessmentsConsumer);
    }

    static List<SchemaFact> schemaFacts() {
        return LabContainers.readAll(cfg, cfg.factsTopic(), Clients::factsConsumer);
    }

    static List<RolloutEvent> rolloutEvents() {
        return LabContainers.readAll(cfg, cfg.rolloutEventsTopic(), Clients::rolloutConsumer);
    }

    /** Vacía el topic de evaluaciones (deleteRecords hasta el final): el lote vuelve a publicarlo todo. */
    static void emptyAssessments() throws Exception {
        String topic = cfg.assessmentsTopic();
        try (var admin = LabContainers.admin()) {
            var partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions();
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            partitions.forEach(p -> latest.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
            Map<TopicPartition, RecordsToDelete> delete = new HashMap<>();
            admin.listOffsets(latest).all().get()
                    .forEach((tp, info) -> delete.put(tp, RecordsToDelete.beforeOffset(info.offset())));
            admin.deleteRecords(delete).all().get();
        }
        assertTrue(assessments().isEmpty(), "el topic de evaluaciones debería estar vacío");
    }

    /** Un productor de tenant: valores en formato Confluent (0x00 + schema id + datos); el sampler solo mira el id. */
    static void produce(String topic, int... ids) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", LabContainers.bootstrap());
        p.put("key.serializer", ByteArraySerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        try (var producer = new KafkaProducer<byte[], byte[]>(p)) {
            for (int id : ids) {
                byte[] v = ByteBuffer.allocate(6).put((byte) 0).putInt(id).put((byte) 2).array();
                producer.send(new ProducerRecord<>(topic, v)).get();
            }
        }
    }

    static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
