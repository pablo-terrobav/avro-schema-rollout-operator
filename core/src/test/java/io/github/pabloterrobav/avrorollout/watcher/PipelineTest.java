package io.github.pabloterrobav.avrorollout.watcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.SchemaFactType;
import platform.schemaecosystem.v1.schemafacts.StateObserved;

/** Watcher v0.3: siembra desde hechos, huecos y fotos, con volcados reales de _schemas. */
class PipelineTest {

    private static final Instant NOW = Instant.parse("2026-11-10T10:00:00Z");

    @Test
    void sembrarConLosHechosDaElMismoEstadoQueAplicarElLog() throws IOException {
        SchemasProjection replayed = new SchemasProjection("bss", "test");
        List<SchemaFact> facts = new ArrayList<>();
        for (SchemasRecord r : SchemasProjectionTest.dump("/schemas-dump-bss-full.txt")) {
            replayed.apply(r, NOW).forEach(kf -> facts.add(kf.fact()));
        }
        SchemasProjection seeded = new SchemasProjection("bss", "test");
        facts.forEach(seeded::seed);
        assertEquals(state(replayed), state(seeded));
    }

    @Test
    void h01ArranqueEnCalienteSobreLogCompactado() throws IOException {
        // Lo publicado antes de la parada: 0..30 sin compactar más 31 (FULL) y 32 (FORWARD) de ping.
        SchemasProjection before = new SchemasProjection("bss", "test");
        List<SchemaFact> published = new ArrayList<>();
        SchemasProjectionTest.dump("/schemas-dump-bss-full.txt")
                .forEach(r -> before.apply(r, NOW).forEach(kf -> published.add(kf.fact())));
        SchemasProjectionTest.dump("/schemas-dump-bss-compacted.txt").stream()
                .filter(r -> r.offset() == 31 || r.offset() == 32)
                .forEach(r -> before.apply(r, NOW).forEach(kf -> published.add(kf.fact())));

        // Al volver, _schemas está compactado: faltan 31, 32, 37 y 38 (volcado real de H-01).
        List<SchemasRecord> log = SchemasProjectionTest.dump("/schemas-dump-bss-h01.txt");
        Map<Long, List<SchemaFact>> out = run(new Checkpoint(32, Set.of(), published), log);

        // 1) El hueco 37-38 se publica justo antes del 39, con su posición.
        SchemaFact gap = out.get(38L).get(0);
        assertEquals(SchemaFactType.SOURCE_GAP_DETECTED, gap.getHeader().getEventType());
        assertEquals(37L, gap.getSourceGap().getFirstMissingOffset());
        assertEquals(38L, gap.getSourceGap().getLastMissingOffset());
        assertEquals("bss/_global", SubjectRefs.key(gap.getSubjectRef(), gap.getSubjectName()));
        // 2) El from del 39 sale de lo publicado (32 = FORWARD), no de un _schemas al que le falta el 32.
        var c39 = out.get(39L).get(0).getCompatibilityChanged();
        assertEquals("FORWARD", c39.getFrom());
        assertEquals("FULL", c39.getTo());
        assertEquals("FULL", out.get(40L).get(0).getCompatibilityChanged().getFrom());
        // 3) Nada antes del checkpoint y un único hueco.
        assertTrue(out.keySet().stream().allMatch(o -> o > 32));
        assertEquals(1, out.values().stream().flatMap(List::stream)
                .filter(f -> f.getHeader().getEventType() == SchemaFactType.SOURCE_GAP_DETECTED).count());
    }

    @Test
    void h01ComportamientoDeLaV02() throws IOException {
        // Referencia: reconstruir desde _schemas (v0.2) da from=null en el 39.
        SchemasProjection v02 = new SchemasProjection("bss", "test");
        SchemaFact f39 = null;
        for (SchemasRecord r : SchemasProjectionTest.dump("/schemas-dump-bss-h01.txt")) {
            var facts = v02.apply(r, NOW);
            if (r.offset() == 39) {
                f39 = facts.get(0).fact();
            }
        }
        assertNull(f39.getCompatibilityChanged().getFrom());
    }

    @Test
    void enFrioSoloFotos() throws IOException {
        List<SchemasRecord> log = SchemasProjectionTest.dump("/schemas-dump-bss-compacted.txt");
        Map<Long, List<SchemaFact>> out = run(Checkpoint.COLD, log);
        assertEquals(Set.of(32L), out.keySet());
        assertTrue(out.get(32L).stream().allMatch(f -> f.getHeader().getEventType() == SchemaFactType.STATE_OBSERVED));
    }

    @Test
    void fotoAMediasSeCompletaSinDuplicar() throws IOException {
        List<SchemasRecord> log = SchemasProjectionTest.dump("/schemas-dump-bss-compacted.txt");
        List<SchemaFact> full = run(Checkpoint.COLD, log).get(32L);
        // Simula una caída tras publicar los 3 primeros hechos de la foto.
        List<SchemaFact> partial = full.subList(0, 3);
        Set<String> ids = partial.stream().map(f -> f.getHeader().getEventId()).collect(Collectors.toSet());
        List<SchemaFact> resumed = run(new Checkpoint(32, ids, partial), log).get(32L);

        Set<String> all = new HashSet<>(ids);
        resumed.forEach(f -> assertTrue(all.add(f.getHeader().getEventId()), "duplicado"));
        assertEquals(full.stream().map(f -> f.getHeader().getEventId()).collect(Collectors.toSet()), all);
    }

    /** Ejecuta el pipeline sobre un log y agrupa lo publicado por offset de origen. */
    private static Map<Long, List<SchemaFact>> run(Checkpoint cp, List<SchemasRecord> log) {
        Map<Long, List<SchemaFact>> out = new TreeMap<>();
        long end = log.get(log.size() - 1).offset() + 1;
        Pipeline p = new Pipeline("bss", "test", cp, end, kf -> {
            String pos = kf.fact().getHeader().getSourcePosition();
            out.computeIfAbsent(Long.parseLong(pos.substring(pos.lastIndexOf(':') + 1)), k -> new ArrayList<>())
                    .add(kf.fact());
        });
        log.forEach(p::onRecord);
        p.onPosition(end);
        return out;
    }

    private static Map<String, StateObserved> state(SchemasProjection p) {
        return p.snapshot(0, NOW).stream().collect(Collectors.toMap(
                SchemasProjection.KeyedFact::key, kf -> kf.fact().getStateObserved(), (a, b) -> a, TreeMap::new));
    }
}
