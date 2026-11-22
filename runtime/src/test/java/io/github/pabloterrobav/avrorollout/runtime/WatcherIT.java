package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import io.github.pabloterrobav.avrorollout.runtime.watcher.WatcherProcess;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.SchemaFactType;

/**
 * El Watcher contra un Kafka y un SR reales: {@code _schemas} → {@code schemafacts}. Comprueba lo que los tests
 * unitarios no pueden: el checkpoint deducido del propio topic (D-38), que relanzar no duplica y que la
 * serialización con el contrato registrado (sin auto-registro, D-42) funciona de verdad.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WatcherIT {

    static final String CLUSTER = "itw";
    static final String SUBJECT = CLUSTER + ".sales.quote.v1-value";
    static final String V1 = """
            {"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"}]}""";
    static final String V2 = """
            {"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"note","type":["null","string"],"default":null}]}""";

    static ProcessConfig cfg;

    @BeforeAll
    static void setUp() {
        cfg = LabContainers.cluster(CLUSTER);
        LabContainers.setCompatibility(SUBJECT, "FORWARD");
        LabContainers.register(SUBJECT, V1);
    }

    @Test
    @Order(1)
    void arranqueEnFrioPublicaUnaFotoDelEstado() {
        int n = WatcherProcess.publishOnce(cfg);

        List<SchemaFact> mine = factsOf(SUBJECT);
        assertTrue(n > 0, "en frío se publica una foto");
        assertEquals(1, mine.size(), "una foto por subject: " + mine);
        assertEquals(SchemaFactType.STATE_OBSERVED, mine.get(0).getHeader().getEventType());
    }

    @Test
    @Order(2)
    void relanzarSinCambiosNoPublicaNada() {
        int before = facts().size();

        assertEquals(0, WatcherProcess.publishOnce(cfg), "el checkpoint sale del topic de hechos: nada nuevo");
        assertEquals(before, facts().size());
    }

    @Test
    @Order(3)
    void unaVersionNuevaSePublicaUnaSolaVez() {
        LabContainers.register(SUBJECT, V2);

        assertEquals(1, WatcherProcess.publishOnce(cfg), "una transición por record nuevo de _schemas");
        assertEquals(0, WatcherProcess.publishOnce(cfg), "y relanzar no la repite");

        List<SchemaFact> mine = factsOf(SUBJECT);
        SchemaFact last = mine.get(mine.size() - 1);
        assertEquals(SchemaFactType.VERSION_REGISTERED, last.getHeader().getEventType());
        assertEquals(2, last.getVersionRegistered().getVersion());
        assertEquals(Integer.valueOf(1), last.getVersionRegistered().getPreviousVersion());
        assertTrue(last.getVersionRegistered().getSchemaText().contains("note"), "el hecho lleva el texto del esquema");
    }

    static List<SchemaFact> facts() {
        return LabContainers.readAll(cfg, cfg.factsTopic(), Clients::factsConsumer);
    }

    static List<SchemaFact> factsOf(String subject) {
        return facts().stream().filter(f -> subject.equals(f.getSubjectName()))
                .sorted(java.util.Comparator.comparingLong(f -> Long.parseLong(f.getHeader().getSourcePosition().replaceAll(".*:", ""))))
                .toList();
    }
}
