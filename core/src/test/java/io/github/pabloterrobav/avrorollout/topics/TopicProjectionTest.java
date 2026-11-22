package io.github.pabloterrobav.avrorollout.topics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import io.github.pabloterrobav.avrorollout.topics.TopicProjection.TopicInfo;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.topicfacts.TopicFact;
import platform.schemaecosystem.v1.topicfacts.TopicFactType;

class TopicProjectionTest {

    private static final Instant T = Instant.parse("2026-11-12T10:00:00Z");
    private static final String NIMBUS = "bss.sales.quote.v1.nimbus";
    private static final String KOALA = "bss.sales.quote.v1.koala";

    private static TopicProjection p() {
        return new TopicProjection("bss", "test");
    }

    private static TopicInfo info(int parts, Map<String, String> cfg) {
        return new TopicInfo(parts, 1, cfg);
    }

    private static Map<String, TopicInfo> snap(Object... kv) {
        var m = new java.util.HashMap<String, TopicInfo>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], (TopicInfo) kv[i + 1]);
        }
        return m;
    }

    private static List<TopicFactType> types(List<TopicFact> fs) {
        return fs.stream().map(f -> f.getHeader().getEventType()).toList();
    }

    @Test
    void laPrimeraFotoMarcaBaselineYSoloVenLosTopicsDeTenant() {
        var out = p().observe(snap(NIMBUS, info(2, Map.of()), "bss.platform.schemafacts.v1", info(3, Map.of()), "otro", info(1, Map.of())), T);
        assertEquals(1, out.size());
        var c = out.get(0).getTopicCreated();
        assertTrue(c.getBaseline());
        assertEquals("nimbus", c.getTenant());
        assertEquals("bss.sales.quote.v1-value", out.get(0).getSubjectName());
        assertEquals(null, c.getCreatedBy());
    }

    @Test
    void unTopicNuevoDespuesDeLaPrimeraFotoNoEsBaseline() {
        var p = p();
        p.observe(snap(NIMBUS, info(2, Map.of())), T).forEach(p::seed);
        var out = p.observe(snap(NIMBUS, info(2, Map.of()), KOALA, info(2, Map.of())), T.plusSeconds(5));
        assertEquals(1, out.size());
        assertFalse(out.get(0).getTopicCreated().getBaseline());
    }

    @Test
    void fotoIdenticaNoEmiteNada() {
        var p = p();
        p.observe(snap(NIMBUS, info(2, Map.of("retention.ms", "1000"))), T);
        assertTrue(p.observe(snap(NIMBUS, info(2, Map.of("retention.ms", "1000"))), T.plusSeconds(5)).isEmpty());
    }

    @Test
    void cambiosDeConfiguracionYParticionesSonHechosPropios() {
        var p = p();
        p.observe(snap(NIMBUS, info(2, Map.of("retention.ms", "1000"))), T);
        var out = p.observe(snap(NIMBUS, info(4, Map.of("retention.ms", "5000", "cleanup.policy", "compact"))), T.plusSeconds(5));
        assertEquals(List.of(TopicFactType.TOPIC_PARTITIONS_INCREASED, TopicFactType.TOPIC_CONFIG_CHANGED), types(out));
        assertEquals(2, out.get(0).getTopicPartitionsIncreased().getFrom());
        assertEquals(4, out.get(0).getTopicPartitionsIncreased().getTo());
        var ch = out.get(1).getTopicConfigChanged().getChanges();
        assertEquals("1000", ch.get("retention.ms").getFrom());
        assertEquals("5000", ch.get("retention.ms").getTo());
        assertEquals(null, ch.get("cleanup.policy").getFrom());
    }

    @Test
    void quitarUnaConfigPropiaTienePorDestinoNull() {
        var p = p();
        p.observe(snap(NIMBUS, info(2, Map.of("retention.ms", "1000"))), T);
        var out = p.observe(snap(NIMBUS, info(2, Map.of())), T.plusSeconds(5));
        assertEquals(null, out.get(0).getTopicConfigChanged().getChanges().get("retention.ms").getTo());
    }

    @Test
    void borrarYRecrearGeneraHechosConIdsDistintos() {
        var p = p();
        var c1 = p.observe(snap(NIMBUS, info(2, Map.of())), T);
        var d = p.observe(snap(), T.plusSeconds(5));
        assertEquals(List.of(TopicFactType.TOPIC_DELETED), types(d));
        var c2 = p.observe(snap(NIMBUS, info(2, Map.of())), T.plusSeconds(10));
        assertEquals(List.of(TopicFactType.TOPIC_CREATED), types(c2));
        assertTrue(!c1.get(0).getHeader().getEventId().equals(c2.get(0).getHeader().getEventId()));
        assertTrue(p.live().containsKey(NIMBUS));
    }

    @Test
    void siembraDesdeLosHechosYRetomaSinRepetir() {
        var a = p();
        var facts = new java.util.ArrayList<>(a.observe(snap(NIMBUS, info(2, Map.of("retention.ms", "1"))), T));
        facts.addAll(a.observe(snap(NIMBUS, info(3, Map.of("retention.ms", "2"))), T.plusSeconds(5)));
        var b = p();
        facts.forEach(b::seed);
        assertEquals(Map.of(NIMBUS, 3), b.live());
        assertEquals(Map.of("retention.ms", "2"), b.configsOf(NIMBUS));
        assertTrue(b.observe(snap(NIMBUS, info(3, Map.of("retention.ms", "2"))), T.plusSeconds(10)).isEmpty());
    }
}
