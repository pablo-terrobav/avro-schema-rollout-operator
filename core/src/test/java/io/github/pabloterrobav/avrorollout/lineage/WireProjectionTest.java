package io.github.pabloterrobav.avrorollout.lineage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.TopicSample;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.VersionRef;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.lineagefacts.LineageFactType;

class WireProjectionTest {

    private static final Instant NOW = Instant.parse("2026-11-12T10:00:00Z");
    private static final String SUBJECT = "bss.sales.quote.v1-value";
    private static final String TOPIC = "bss.sales.quote.v1.nimbus";
    private static final Map<String, Map<Integer, VersionRef>> IDS = Map.of(SUBJECT,
            Map.of(10, new VersionRef(1, "sha256:a"), 11, new VersionRef(2, "sha256:b")));

    private static WireProjection p() {
        return new WireProjection("bss", "test");
    }

    private static Map<String, TopicSample> sample(boolean exhaustive, Object... idTs) {
        var m = new java.util.HashMap<Integer, Long>();
        for (int i = 0; i < idTs.length; i += 2) {
            m.put((Integer) idTs[i], (Long) idTs[i + 1]);
        }
        return Map.of(TOPIC, new TopicSample(m, exhaustive));
    }

    @Test
    void primerUsoEmiteUnHechoPorIdConVersionYFecha() {
        var p = p();
        List<LineageFact> out = p.observe(sample(true, 10, 1000L, 11, 2000L), IDS, NOW);
        assertEquals(2, out.size());
        var f = out.get(0);
        assertEquals(LineageFactType.SCHEMA_ID_FIRST_SEEN, f.getHeader().getEventType());
        assertEquals(1, f.getSchemaIdFirstSeen().getVersion());
        assertEquals("nimbus", f.getSchemaIdFirstSeen().getTenant());
        assertEquals(Instant.ofEpochMilli(1000), f.getSchemaIdFirstSeen().getFirstSeenAt());
        assertEquals(Instant.ofEpochMilli(1000), f.getHeader().getOccurredAt());
        assertEquals(Instant.ofEpochMilli(2000), p.firstSeen(SUBJECT, 2).orElseThrow());
    }

    @Test
    void muestraIdenticaNoEmiteNada() {
        var p = p();
        p.observe(sample(true, 10, 1000L), IDS, NOW);
        assertTrue(p.observe(sample(true, 10, 1000L), IDS, NOW.plusSeconds(5)).isEmpty());
    }

    @Test
    void idDeOtroContratoQuedaComoHuerfano() {
        var out = p().observe(sample(true, 99, 1000L), IDS, NOW);
        assertEquals(1, out.size());
        assertEquals(null, out.get(0).getSchemaIdFirstSeen().getVersion());
    }

    @Test
    void retiraSoloConLecturaExhaustiva() {
        var p = p();
        p.observe(sample(true, 10, 1000L, 11, 2000L), IDS, NOW);
        assertTrue(p.observe(sample(false, 11, 2000L), IDS, NOW.plusSeconds(5)).isEmpty());
        assertEquals(Set.of(1, 2), p.liveVersions(SUBJECT));
        var out = p.observe(sample(true, 11, 2000L), IDS, NOW.plusSeconds(10));
        assertEquals(1, out.size());
        assertEquals(LineageFactType.SCHEMA_ID_RETIRED, out.get(0).getHeader().getEventType());
        assertEquals(1, out.get(0).getSchemaIdRetired().getVersion());
        assertEquals(2, p.floor(SUBJECT).getAsInt());
    }

    @Test
    void siembraDesdeLosHechosYNoRepite() {
        var a = p();
        List<LineageFact> facts = a.observe(sample(true, 10, 1000L), IDS, NOW);
        var b = p();
        facts.forEach(b::seed);
        assertTrue(b.observe(sample(true, 10, 1000L), IDS, NOW.plusSeconds(5)).isEmpty());
        assertEquals(Instant.ofEpochMilli(1000), b.firstSeen(SUBJECT, 1).orElseThrow());
    }

    @Test
    void reaparicionTrasRetiroGeneraNuevoIdDeEvento() {
        var p = p();
        var first = p.observe(sample(true, 10, 1000L), IDS, NOW);
        p.observe(sample(true, 11, 2000L), IDS, NOW.plusSeconds(1));
        var again = p.observe(sample(true, 10, 3000L, 11, 2000L), IDS, NOW.plusSeconds(2));
        assertEquals(1, again.stream().filter(f -> f.getHeader().getEventType() == LineageFactType.SCHEMA_ID_FIRST_SEEN).count());
        assertTrue(!first.get(0).getHeader().getEventId().equals(again.get(0).getHeader().getEventId()));
    }

    @Test
    void ignoraTopicsQueNoSonDeTenant() {
        var m = Map.of("bss.platform.schemafacts.v1", new TopicSample(Map.of(1, 1L), true), "otro", new TopicSample(Map.of(1, 1L), true));
        assertTrue(p().observe(m, IDS, NOW).isEmpty());
    }

    @Test
    void losIdsDeUnTopicBorradoSeRetiran() {
        var p = p();
        p.observe(sample(true, 10, 1000L, 11, 2000L), IDS, Set.of(TOPIC), NOW);
        var out = p.observe(Map.of(), IDS, Set.of("otro-topic"), NOW.plusSeconds(5));
        assertEquals(2, out.size());
        assertTrue(out.stream().allMatch(f -> f.getHeader().getEventType() == platform.schemaecosystem.v1.lineagefacts.LineageFactType.SCHEMA_ID_RETIRED));
        assertTrue(out.get(0).getSchemaIdRetired().getReason().contains("ya no existe"));
        assertTrue(p.liveVersions(SUBJECT).isEmpty());
        assertTrue(p.observe(Map.of(), IDS, Set.of("otro-topic"), NOW.plusSeconds(10)).isEmpty());
    }

    @Test
    void sinSaberQueTopicsExistenNoSeRetiraNada() {
        var p = p();
        p.observe(sample(true, 10, 1000L), IDS, NOW);
        assertTrue(p.observe(Map.of(), IDS, NOW.plusSeconds(5)).isEmpty());
    }
}
