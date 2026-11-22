package io.github.pabloterrobav.avrorollout.watcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.schemafacts.ConfigScope;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.SchemaFactType;

/** La proyección contra el volcado real de _schemas de la Fase 1 (docs/diario/05 §6b). */
class SchemasProjectionTest {

    private static final Instant NOW = Instant.parse("2026-11-10T10:00:00Z");
    private final Map<Long, SchemasProjection.KeyedFact> byOffset = new TreeMap<>();

    @BeforeEach
    void replayDump() throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        for (SchemasRecord r : dump()) {
            for (SchemasProjection.KeyedFact kf : p.apply(r, NOW)) {
                byOffset.put(r.offset(), kf);
            }
        }
    }

    @Test
    void noopsYRegistrosSinCambioNoGeneranHechos() {
        // 0,1,15,16,18,19 son NOOP. Todos los demás (2..14 y 17) son cambios reales.
        assertEquals(List.of(2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L, 13L, 14L, 17L),
                List.copyOf(byOffset.keySet()));
    }

    @Test
    void tiposDeHechoPorOffset() {
        Map<Long, SchemaFactType> expected = Map.ofEntries(
                Map.entry(2L, SchemaFactType.COMPATIBILITY_CHANGED),
                Map.entry(3L, SchemaFactType.VERSION_REGISTERED),
                Map.entry(4L, SchemaFactType.COMPATIBILITY_CHANGED),
                Map.entry(5L, SchemaFactType.VERSION_REGISTERED),
                Map.entry(6L, SchemaFactType.COMPATIBILITY_CHANGED),
                Map.entry(7L, SchemaFactType.VERSION_REGISTERED),
                Map.entry(8L, SchemaFactType.MODE_CHANGED),
                Map.entry(9L, SchemaFactType.MODE_CHANGED),
                Map.entry(10L, SchemaFactType.VERSION_SOFT_DELETED),
                Map.entry(11L, SchemaFactType.VERSION_HARD_DELETED),
                Map.entry(12L, SchemaFactType.SUBJECT_DELETED),
                Map.entry(13L, SchemaFactType.COMPATIBILITY_CHANGED),
                Map.entry(14L, SchemaFactType.COMPATIBILITY_CHANGED),
                Map.entry(17L, SchemaFactType.VERSION_REGISTERED));
        expected.forEach((offset, type) ->
                assertEquals(type, fact(offset).getHeader().getEventType(), "offset " + offset));
    }

    @Test
    void laVentanaBackwardQuedaRegistradaComoTresHechos() {
        // La excepción BACKWARD coordinada (docs/diario/03) se ve en _schemas como bajar -> registrar -> restaurar.
        var down = fact(4).getCompatibilityChanged();
        assertEquals("FORWARD", down.getFrom());
        assertEquals("BACKWARD", down.getTo());
        assertEquals(ConfigScope.SUBJECT, down.getScope());

        var v2 = fact(5).getVersionRegistered();
        assertEquals(2, v2.getVersion());
        assertEquals(2, v2.getSchemaId());
        assertEquals(1, v2.getPreviousVersion());
        assertTrue(v2.getFingerprint().startsWith("sha256:"));

        var up = fact(6).getCompatibilityChanged();
        assertEquals("BACKWARD", up.getFrom());
        assertEquals("FORWARD", up.getTo());
    }

    @Test
    void primeraVersionNoTieneAnterior() {
        assertNull(fact(3).getVersionRegistered().getPreviousVersion());
    }

    @Test
    void hardDeleteConservaElSchemaIdConocido() {
        // El tombstone no trae valor: el id sale del estado (el soft delete del offset 10).
        var hard = fact(11).getVersionHardDeleted();
        assertEquals(1, hard.getVersion());
        assertEquals(1, hard.getSchemaId());
    }

    @Test
    void deleteSubjectEsSoftYLlevaLaVersionHasta() {
        var del = fact(12).getSubjectDeleted();
        assertEquals(1, del.getUpToVersion());
        assertFalse(del.getPermanent());
    }

    @Test
    void configGlobalSinSubject() {
        SchemaFact f = fact(13);
        assertEquals(ConfigScope.GLOBAL, f.getCompatibilityChanged().getScope());
        assertNull(f.getCompatibilityChanged().getFrom()); // el default implícito del SR no está en _schemas
        assertEquals("bss/_global", byOffset.get(13L).key());
    }

    @Test
    void claveYSubjectRefSiguenLaNomenclatura() {
        assertEquals("bss/customers/accountcreated/v1", byOffset.get(5L).key());
        var ref = fact(5).getSubjectRef();
        assertEquals("customers", ref.getDomain());
        assertEquals("accountcreated", ref.getSubject());
        assertEquals("v1", ref.getMajorVersion());
        assertEquals("bss/lab/ping/v1", byOffset.get(17L).key());
    }

    @Test
    void eventIdDeterministaYPosicionDeOrigen() throws IOException {
        // Un segundo replay (reinicio del Watcher) produce exactamente los mismos ids.
        SchemasProjection again = new SchemasProjection("bss", "test");
        List<String> ids = new ArrayList<>();
        for (SchemasRecord r : dump()) {
            again.apply(r, Instant.now()).forEach(kf -> ids.add(kf.fact().getHeader().getEventId()));
        }
        assertEquals(byOffset.values().stream().map(kf -> kf.fact().getHeader().getEventId()).toList(), ids);
        assertEquals("_schemas@bss:17", fact(17).getHeader().getSourcePosition());
        assertEquals(Instant.ofEpochMilli(1794342053519L), fact(17).getHeader().getOccurredAt());
    }

    @Test
    void reRegistroIdenticoNoGeneraHecho() throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        SchemasRecord v1 = dump().stream().filter(r -> r.offset() == 3).findFirst().orElseThrow();
        assertEquals(1, p.apply(v1, NOW).size());
        SchemasRecord same = new SchemasRecord(99, v1.timestamp(), v1.keyType(), v1.subject(), v1.version(), v1.value());
        assertEquals(0, p.apply(same, NOW).size());
    }

    private SchemaFact fact(long offset) {
        return byOffset.get(offset).fact();
    }

    static List<SchemasRecord> dump() throws IOException {
        return dump("/schemas-dump-bss.txt");
    }

    static List<SchemasRecord> dump(String resource) throws IOException {
        List<SchemasRecord> out = new ArrayList<>();
        try (InputStream in = SchemasProjectionTest.class.getResourceAsStream(resource)) {
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (line.isBlank() || line.startsWith("#")) {
                    continue;
                }
                String[] parts = line.split(" \\| ", 4);
                long ts = Long.parseLong(parts[0].substring("CreateTime:".length()));
                long offset = Long.parseLong(parts[1].substring("Offset:".length()));
                String value = parts[3].equals("null") ? null : parts[3];
                out.add(SchemasRecordParser.parse(offset, ts, parts[2], value));
            }
        }
        return out;
    }
}
