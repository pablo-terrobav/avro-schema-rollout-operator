package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.List;
import java.util.function.Predicate;
import io.github.pabloterrobav.avrorollout.runtime.watcher.WatcherProcess;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.SchemaFactType;

/**
 * El Watcher en vivo, el modo {@code run} (docs/diario/08, fase 9, §9.4: B1). {@link WatcherIT} prueba
 * {@code publishOnce}; aquí corre en un hilo sin parar al final: lo que llega después de ponerse al día, y la
 * reanudación desde el checkpoint de lo registrado mientras estaba parado.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WatcherLiveIT {

    static final String CLUSTER = "itwv";
    static final String SUBJECT = CLUSTER + ".sales.invoice.v1-value";
    static final String V1 = """
            {"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"}]}""";
    static final String V2 = """
            {"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"note","type":["null","string"],"default":null}]}""";
    static final String V3 = """
            {"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"note","type":["null","string"],"default":null},
             {"name":"channel","type":["null","string"],"default":null}]}""";

    static ProcessConfig cfg;
    static Stop stop;
    static Thread thread;

    @BeforeAll
    static void setUp() {
        cfg = LabContainers.cluster(CLUSTER);
        LabContainers.setCompatibility(SUBJECT, "FORWARD");
        LabContainers.register(SUBJECT, V1); // existía antes de desplegar el Watcher
    }

    @AfterAll
    static void tearDown() throws InterruptedException {
        stopWatcher();
    }

    @Test
    @Order(1)
    void enFrioPublicaLaFotoYSigueEnVivo() {
        startWatcher();
        await("la foto de " + SUBJECT, f -> type(f) == SchemaFactType.STATE_OBSERVED);

        LabContainers.register(SUBJECT, V2); // con el Watcher ya en vivo
        await("la v2 de " + SUBJECT, registered(2));
        pause(3_000);
        assertEquals(List.of(SchemaFactType.STATE_OBSERVED, SchemaFactType.VERSION_REGISTERED), types(),
                "una foto y la v2, una vez cada una");
    }

    @Test
    @Order(2)
    void loRegistradoConElWatcherParadoSePublicaAlReanudar() throws InterruptedException {
        stopWatcher();
        LabContainers.register(SUBJECT, V3); // con el Watcher parado

        startWatcher();
        await("la v3 de " + SUBJECT + " tras reanudar", registered(3));
        pause(3_000);
        assertEquals(List.of(SchemaFactType.STATE_OBSERVED, SchemaFactType.VERSION_REGISTERED,
                        SchemaFactType.VERSION_REGISTERED), types(),
                "reanuda desde el checkpoint: ni otra foto ni la v2 repetida");
        SchemaFact v3 = factsOf(SUBJECT).stream().filter(registered(3)).findFirst().orElseThrow();
        assertEquals(Integer.valueOf(2), v3.getVersionRegistered().getPreviousVersion());
    }

    // ---- ayudas --------------------------------------------------------------------------------------

    static void startWatcher() {
        stop = Stop.manual();
        thread = new Thread(() -> WatcherProcess.run(cfg, stop), "watcher-live");
        thread.setDaemon(true);
        thread.start();
    }

    static void stopWatcher() throws InterruptedException {
        if (thread == null) {
            return;
        }
        stop.request();
        thread.join(15_000);
        assertFalse(thread.isAlive(), "el Watcher en vivo no se ha parado en 15 s");
        thread = null;
    }

    static SchemaFactType type(SchemaFact f) {
        return f.getHeader().getEventType();
    }

    static Predicate<SchemaFact> registered(int version) {
        return f -> f.getVersionRegistered() != null && f.getVersionRegistered().getVersion() == version;
    }

    static List<SchemaFactType> types() {
        return factsOf(SUBJECT).stream().map(WatcherLiveIT::type).toList();
    }

    /** Espera (hasta 30 s) a que el Watcher publique un hecho del subject que cumpla {@code p}. */
    static void await(String what, Predicate<SchemaFact> p) {
        long deadline = System.currentTimeMillis() + 30_000;
        do {
            if (factsOf(SUBJECT).stream().anyMatch(p)) {
                return;
            }
            pause(500);
        } while (System.currentTimeMillis() < deadline);
        fail(what + ": no apareció en 30 s. Publicados: " + types());
    }

    static List<SchemaFact> factsOf(String subject) {
        return LabContainers.readAll(cfg, cfg.factsTopic(), Clients::factsConsumer).stream()
                .filter(f -> subject.equals(f.getSubjectName()))
                .sorted(java.util.Comparator.comparingLong(
                        f -> Long.parseLong(f.getHeader().getSourcePosition().replaceAll(".*:", ""))))
                .toList();
    }

    static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
