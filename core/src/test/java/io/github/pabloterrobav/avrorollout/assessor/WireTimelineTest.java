package io.github.pabloterrobav.avrorollout.assessor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.TopicSample;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.VersionRef;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;

/** El suelo del wire en un instante (docs/diario/08 §8.9), con hechos generados por el sampler real. */
class WireTimelineTest {

    private static final String SUBJECT = "bss.sales.quote.v1-value";
    private static final String NIMBUS = "bss.sales.quote.v1.nimbus";
    private static final String KOALA = "bss.sales.quote.v1.koala";
    /** ids 10, 11, 12 → v1, v2, v3; el 99 no es del subject. */
    private static final Map<String, Map<Integer, VersionRef>> IDS = Map.of(SUBJECT,
            Map.of(10, new VersionRef(1, "a"), 11, new VersionRef(2, "b"), 12, new VersionRef(3, "c")));

    private static Instant t(long seconds) {
        return Instant.ofEpochSecond(seconds);
    }

    /** Una muestra exhaustiva de un tenant topic, observada en {@code now}: id → segundo del mensaje más antiguo. */
    private static List<LineageFact> sample(WireProjection p, String topic, Instant now, Map<Integer, Long> idSeconds) {
        var ms = new java.util.HashMap<Integer, Long>();
        idSeconds.forEach((id, s) -> ms.put(id, s * 1000));
        return p.observe(Map.of(topic, new TopicSample(ms, true)), IDS, now);
    }

    @Test
    void sinHechosDelWireNoHaySuelo() {
        assertEquals(OptionalInt.empty(), new WireTimeline().floorAt(SUBJECT, t(1000)));
    }

    @Test
    void elSueloEsLaVersionMasBajaPresenteEnEseInstante() {
        var p = new WireProjection("bss", "t");
        var w = new WireTimeline();
        sample(p, NIMBUS, t(100), Map.of(10, 10L, 11, 50L)).forEach(w::apply);
        assertEquals(OptionalInt.empty(), w.floorAt(SUBJECT, t(5)), "antes del primer mensaje");
        assertEquals(OptionalInt.of(1), w.floorAt(SUBJECT, t(10)), "desde el mensaje v1, incluido");
        assertEquals(OptionalInt.of(1), w.floorAt(SUBJECT, t(60)));
    }

    @Test
    void alRetirarseLaV1ElSueloSubeDesdeLaRetiradaNoAntes() {
        var p = new WireProjection("bss", "t");
        var w = new WireTimeline();
        sample(p, NIMBUS, t(100), Map.of(10, 10L, 11, 50L)).forEach(w::apply);
        sample(p, NIMBUS, t(500), Map.of(11, 50L)).forEach(w::apply); // la v1 caducó: se retira en t=500
        assertEquals(OptionalInt.of(1), w.floorAt(SUBJECT, t(499)), "antes de la retirada, la v1 seguía");
        assertEquals(OptionalInt.of(2), w.floorAt(SUBJECT, t(500)));
        assertEquals(OptionalInt.of(1), w.floorAt(SUBJECT, t(20)), "el pasado no cambia");
    }

    @Test
    void cuentanTodosLosTenantsYUnIdAjenoNo() {
        var p = new WireProjection("bss", "t");
        var w = new WireTimeline();
        sample(p, NIMBUS, t(100), Map.of(12, 30L, 99, 1L)).forEach(w::apply);
        sample(p, KOALA, t(100), Map.of(11, 40L)).forEach(w::apply);
        assertEquals(OptionalInt.of(3), w.floorAt(SUBJECT, t(35)), "el 99 (sin versión) no cuenta; koala aún no");
        assertEquals(OptionalInt.of(2), w.floorAt(SUBJECT, t(45)), "koala tiene la v2");
    }

    @Test
    void unIdQueVuelveAAparecerAbreOtroIntervalo() {
        var p = new WireProjection("bss", "t");
        var w = new WireTimeline();
        sample(p, NIMBUS, t(100), Map.of(10, 10L, 12, 20L)).forEach(w::apply);
        sample(p, NIMBUS, t(200), Map.of(12, 20L)).forEach(w::apply); // v1 retirada en t=200
        sample(p, NIMBUS, t(300), Map.of(10, 250L, 12, 20L)).forEach(w::apply); // reinyectada: mensaje de t=250
        assertEquals(OptionalInt.of(3), w.floorAt(SUBJECT, t(220)));
        assertEquals(OptionalInt.of(1), w.floorAt(SUBJECT, t(260)));
    }

    @Test
    void unTopicBorradoRetiraSusIds() {
        var p = new WireProjection("bss", "t");
        var w = new WireTimeline();
        sample(p, NIMBUS, t(100), Map.of(10, 10L)).forEach(w::apply);
        p.observe(Map.of(), IDS, java.util.Set.of(), t(400)).forEach(w::apply); // ya no existe ningún topic
        assertEquals(OptionalInt.of(1), w.floorAt(SUBJECT, t(399)));
        assertEquals(OptionalInt.empty(), w.floorAt(SUBJECT, t(400)), "sin mensajes: no hay datos del wire");
    }
}
