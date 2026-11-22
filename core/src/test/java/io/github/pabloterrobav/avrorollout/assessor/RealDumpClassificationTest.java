package io.github.pabloterrobav.avrorollout.assessor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.common.ChangeClass;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.watcher.SchemasRecord;
import io.github.pabloterrobav.avrorollout.watcher.SchemasRecordParser;
import org.apache.avro.Schema;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Clasificación de los esquemas reales que el SR 7.9 registró en el laboratorio (volcado de _schemas). */
class RealDumpClassificationTest {

    /** subject -> versión -> esquema (la primera aparición de cada versión, antes de cualquier borrado). */
    private static final Map<String, TreeMap<Integer, Schema>> SCHEMAS = new TreeMap<>();

    @BeforeAll
    static void load() throws IOException {
        try (var in = RealDumpClassificationTest.class.getResourceAsStream("/schemas-dump-bss-full.txt")) {
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (line.isBlank() || line.startsWith("#")) {
                    continue;
                }
                String[] p = line.split(" \\| ", 4);
                if (p[3].equals("null")) {
                    continue;
                }
                SchemasRecord r = SchemasRecordParser.parse(Long.parseLong(p[1].substring("Offset:".length())), 0, p[2], p[3]);
                if ("SCHEMA".equals(r.keyType())) {
                    SCHEMAS.computeIfAbsent(r.subject(), s -> new TreeMap<>())
                            .putIfAbsent(r.version(), new Schema.Parser().parse(r.value().get("schema").asText()));
                }
            }
        }
    }

    private static ChangeClass vsPrevious(String subject, int version) {
        var versions = SCHEMAS.get(subject);
        var prev = versions.lowerEntry(version);
        return CompatibilityClassifier.classify(versions.get(version),
                List.of(new Existing(prev.getKey(), prev.getValue()))).changeClass();
    }

    private static ChangeClass vsAll(String subject, int version, List<Integer> excluded) {
        var versions = SCHEMAS.get(subject);
        List<Existing> live = new ArrayList<>();
        versions.headMap(version).forEach((v, s) -> {
            if (!excluded.contains(v)) {
                live.add(new Existing(v, s));
            }
        });
        return CompatibilityClassifier.classify(versions.get(version), live).changeClass();
    }

    @Test
    void laExcepcionBackwardDeAccountCreatedEsBackwardOnly() {
        // v1 {id, legacyChannel} -> v2 {id}: el cambio que el escenario 01 solo pudo registrar bajando a BACKWARD.
        assertEquals(ChangeClass.BACKWARD_ONLY, vsPrevious("bss.customers.accountcreated.v1-value", 2));
    }

    @Test
    void lasVersionesDelEscenarioTransitiveSeClasificanComoEsperado() {
        String s = "bss.lab.transitive.v1-value";
        assertEquals(ChangeClass.FULL, vsPrevious(s, 2));           // legacy pasa a tener default
        assertEquals(ChangeClass.FULL, vsPrevious(s, 3));           // frente a v2, quitar legacy es FULL
        assertEquals(ChangeClass.BACKWARD_ONLY, vsAll(s, 3, List.of()),
                "frente a v1 y v2, v3 NO es compatible hacia delante");
    }

    @Test
    void elSoftDeleteDeV1HaceQueV3PaseComoFull() {
        // La hipótesis validada en el lab (docs/diario/05 §6d): con v1 soft-deleted, el SR acepta v3 bajo
        // FORWARD_TRANSITIVE. Es la evasión que un assessment debe poder señalar.
        assertEquals(ChangeClass.FULL, vsAll("bss.lab.transitive.v1-value", 3, List.of(1)));
    }
}
