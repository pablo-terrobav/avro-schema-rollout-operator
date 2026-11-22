package io.github.pabloterrobav.avrorollout.assessor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import io.github.pabloterrobav.avrorollout.common.ChangeClass;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.watcher.SchemasProjection;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.VersionRegistered;

/**
 * Contrato v4 (D-75): el motor de evaluación debe poder trabajar solo con los hechos, sin consultar el SR.
 * Se reproduce el escenario 03 (bss.lab.transitive) con el volcado real.
 */
class FactsAreSelfSufficientTest {

    private static final Instant NOW = Instant.parse("2026-11-12T10:00:00Z");
    private static final String SUBJECT = "bss.lab.transitive.v1-value";

    private static SchemasProjection replay() throws IOException {
        SchemasProjection p = new SchemasProjection("bss", "test");
        DumpFixtures.records("/schemas-dump-bss-full.txt").forEach(r -> p.apply(r, NOW));
        return p;
    }

    private static Schema parse(String text) {
        return new Schema.Parser().parse(text);
    }

    @Test
    void clasificarDesdeLosHechosDaLoMismoQueDesdeElSr() throws IOException {
        // Hechos VERSION_REGISTERED del subject, tal como los publicaría el Watcher.
        SchemasProjection p = new SchemasProjection("bss", "test");
        List<VersionRegistered> registered = new ArrayList<>();
        for (var r : DumpFixtures.records("/schemas-dump-bss-full.txt")) {
            p.apply(r, NOW).stream().map(kf -> kf.fact())
                    .filter(f -> SUBJECT.equals(f.getSubjectName()) && f.getVersionRegistered() != null)
                    .forEach(f -> registered.add(f.getVersionRegistered()));
        }
        assertEquals(3, registered.size());
        registered.forEach(v -> assertNotNull(v.getSchemaText()));

        VersionRegistered v3 = registered.get(2);
        List<Existing> before = registered.subList(0, 2).stream()
                .map(v -> new Existing(v.getVersion(), parse(v.getSchemaText()))).toList();
        var all = CompatibilityClassifier.classify(parse(v3.getSchemaText()), before);
        assertEquals(ChangeClass.BACKWARD_ONLY, all.changeClass(), "v3 frente a v1 y v2");
        assertEquals(ChangeClass.FULL,
                CompatibilityClassifier.classify(parse(v3.getSchemaText()), before.subList(1, 2)).changeClass(),
                "v3 frente a la anterior (v2)");
    }

    @Test
    void laFotoDeUnArranqueEnFrioBastaParaClasificar() throws IOException {
        // Arranque en frío: el motor solo ve STATE_OBSERVED, no las transiciones.
        SchemaFact snapshot = replay().snapshot(30, NOW).stream()
                .filter(kf -> SUBJECT.equals(kf.fact().getSubjectName())).findFirst().orElseThrow().fact();
        var versions = snapshot.getStateObserved().getVersions();
        assertEquals(3, versions.size());
        versions.forEach(v -> assertNotNull(v.getSchemaText()));
        assertEquals(List.of(true, false, false), versions.stream().map(v -> v.getDeleted()).toList());

        Schema v3 = parse(versions.get(2).getSchemaText());
        List<Existing> live = versions.subList(0, 2).stream().filter(v -> !v.getDeleted())
                .map(v -> new Existing(v.getVersion(), parse(v.getSchemaText()))).toList();
        List<Existing> everything = versions.subList(0, 2).stream()
                .map(v -> new Existing(v.getVersion(), parse(v.getSchemaText()))).toList();
        assertEquals(ChangeClass.FULL, CompatibilityClassifier.classify(v3, live).changeClass(),
                "con v1 soft-deleted, v3 parece FULL (la evasión de FORWARD_TRANSITIVE)");
        assertEquals(ChangeClass.BACKWARD_ONLY, CompatibilityClassifier.classify(v3, everything).changeClass(),
                "contando también las borradas, deja de serlo");
    }

    @Test
    void sembrarConHechosConservaElTextoYLaHuellaDeContenido() throws IOException {
        SchemasProjection original = replay();
        List<SchemaFact> published = new ArrayList<>();
        SchemasProjection again = new SchemasProjection("bss", "test");
        DumpFixtures.records("/schemas-dump-bss-full.txt").forEach(r -> again.apply(r, NOW).forEach(kf -> published.add(kf.fact())));

        SchemasProjection seeded = new SchemasProjection("bss", "test");
        published.forEach(seeded::seed);
        assertEquals(original.snapshot(30, NOW).stream().map(kf -> kf.fact().getStateObserved()).toList(),
                seeded.snapshot(30, NOW).stream().map(kf -> kf.fact().getStateObserved()).toList());
    }

    @Test
    void hechosAnterioresALaV4SeSiembranSinTextoYSinRomperNada() throws IOException {
        List<SchemaFact> published = new ArrayList<>();
        SchemasProjection src = new SchemasProjection("bss", "test");
        DumpFixtures.records("/schemas-dump-bss-full.txt").forEach(r -> src.apply(r, NOW).forEach(kf -> published.add(kf.fact())));

        SchemasProjection seeded = new SchemasProjection("bss", "test");
        for (SchemaFact f : published) {
            if (f.getVersionRegistered() != null) {
                // Como un hecho publicado por la v0.3: sin texto ni huella de contenido.
                f = SchemaFact.newBuilder(f).setVersionRegistered(
                        VersionRegistered.newBuilder(f.getVersionRegistered())
                                .setSchemaText(null).setContentFingerprint(null).build()).build();
            }
            seeded.seed(f);
        }
        var versions = seeded.snapshot(30, NOW).stream()
                .filter(kf -> SUBJECT.equals(kf.fact().getSubjectName())).findFirst().orElseThrow()
                .fact().getStateObserved().getVersions();
        assertEquals(3, versions.size());
        versions.forEach(v -> {
            assertNull(v.getSchemaText());
            assertNotNull(v.getFingerprint());
        });
    }
}
