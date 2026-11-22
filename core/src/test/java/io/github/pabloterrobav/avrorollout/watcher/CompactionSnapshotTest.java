package io.github.pabloterrobav.avrorollout.watcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.schemafacts.SchemaFactType;
import platform.schemaecosystem.v1.schemafacts.StateObserved;

/** Escenario (d): la foto de estado sobre _schemas compactado frente al mismo log sin compactar. */
class CompactionSnapshotTest {

    private static final Instant NOW = Instant.parse("2026-11-10T10:00:00Z");

    @Test
    void laFotoEsIdenticaConYSinCompactacion() throws IOException {
        // El compactado se recorta a <= 30 para comparar el mismo tramo del log.
        List<SchemasRecord> compacted = SchemasProjectionTest.dump("/schemas-dump-bss-compacted.txt").stream()
                .filter(r -> r.offset() <= 30).toList();
        assertEquals(snapshot(SchemasProjectionTest.dump("/schemas-dump-bss-full.txt")), snapshot(compacted));
    }

    @Test
    void lasTransicionesNoLoSon() throws IOException {
        // Lo que motivó la foto: tras compactar, la ventana BACKWARD de accountcreated desaparece.
        long full = transitions("/schemas-dump-bss-full.txt");
        long compacted = transitions("/schemas-dump-bss-compacted.txt");
        assertEquals(25, full);
        assertTrue(compacted < full, "compactado: " + compacted);
    }

    @Test
    void contenidoDeLaFoto() throws IOException {
        Map<String, StateObserved> snap = snapshot(SchemasProjectionTest.dump("/schemas-dump-bss-compacted.txt"));

        StateObserved created = snap.get("bss/customers/accountcreated/v1");
        assertEquals("FORWARD", created.getCompatibility());
        assertEquals(1, created.getVersions().size()); // v1 hard-deleted: ya no existe
        assertEquals(2, created.getVersions().get(0).getVersion());

        StateObserved deleted = snap.get("bss/customers/accountdeleted/v1");
        assertTrue(deleted.getVersions().get(0).getDeleted()); // por DELETE_SUBJECT, aunque el SCHEMA diga deleted:false
        assertEquals("READWRITE", deleted.getMode());

        StateObserved transitive = snap.get("bss/lab/transitive/v1");
        assertEquals(List.of(true, false, false),
                transitive.getVersions().stream().map(v -> v.getDeleted()).toList());

        assertEquals("BACKWARD", snap.get("bss/_global").getCompatibility());
        assertEquals("FORWARD", snap.get("bss/lab/ping/v1").getCompatibility()); // 31 FULL -> 32 FORWARD
    }

    @Test
    void cabeceraDeLaFoto() throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        List<SchemasRecord> log = SchemasProjectionTest.dump("/schemas-dump-bss-compacted.txt");
        log.forEach(r -> p.apply(r, NOW));
        var facts = p.snapshot(32, NOW);
        facts.forEach(kf -> {
            assertEquals(SchemaFactType.STATE_OBSERVED, kf.fact().getHeader().getEventType());
            assertEquals("_schemas@bss:32", kf.fact().getHeader().getSourcePosition());
        });
        // ids únicos por clave y deterministas
        assertEquals(facts.size(), facts.stream().map(kf -> kf.fact().getHeader().getEventId()).distinct().count());
        var again = new SchemasProjection("bss", "test");
        log.forEach(r -> again.apply(r, NOW));
        assertEquals(facts.stream().map(kf -> kf.fact().getHeader().getEventId()).toList(),
                again.snapshot(32, NOW).stream().map(kf -> kf.fact().getHeader().getEventId()).toList());
        var global = facts.stream().filter(kf -> kf.key().equals("bss/_global")).findFirst().orElseThrow();
        assertNull(global.fact().getSubjectName());
        assertFalse(global.fact().getStateObserved().getVersions().iterator().hasNext());
    }

    private static Map<String, StateObserved> snapshot(List<SchemasRecord> log) {
        SchemasProjection p = new SchemasProjection("bss", "test");
        log.forEach(r -> p.apply(r, NOW));
        return p.snapshot(999, NOW).stream().collect(Collectors.toMap(
                SchemasProjection.KeyedFact::key, kf -> kf.fact().getStateObserved(), (a, b) -> a, TreeMap::new));
    }

    private static long transitions(String resource) throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        return SchemasProjectionTest.dump(resource).stream().mapToLong(r -> p.apply(r, NOW).size()).sum();
    }
}
