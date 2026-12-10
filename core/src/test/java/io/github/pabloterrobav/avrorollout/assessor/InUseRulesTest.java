package io.github.pabloterrobav.avrorollout.assessor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage;
import io.github.pabloterrobav.avrorollout.watcher.SchemasProjection;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.assessments.ChangeClassification;
import platform.schemaecosystem.v1.assessments.InUseBasis;
import platform.schemaecosystem.v1.assessments.InUseComparison;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.schemafacts.EventHeader;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.VersionRegistered;
import platform.schemaecosystem.v1.schemafacts.VersionRef;

/**
 * C-2 (docs/diario/08 §8): las reglas de cambio deciden con {@code vsInUse}. Los lectores comparan desde la base (el
 * último rollout COMPLETED) y los datos desde el suelo del wire; sin ninguno de los dos, como antes (todas las vivas).
 * Los hechos se construyen a partir de hechos reales del volcado del lab, cambiando subject, versión, esquema e instante.
 */
class InUseRulesTest {

    private static final String S = "bss.pruebas.c2.v1-value";
    private static final Instant NOW = Instant.parse("2026-12-10T12:00:00Z");
    private static SchemaFact registeredTemplate;
    private static SchemaFact softDeletedTemplate;

    // §8.2: v1 con x obligatorio; v2 quita x (la excepción BACKWARD); v3 solo añade un opcional
    private static final String X_V1 = rec("{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"x\",\"type\":\"int\"}");
    private static final String X_V2 = rec("{\"name\":\"a\",\"type\":\"string\"}");
    private static final String X_V3 = rec("{\"name\":\"a\",\"type\":\"string\"},"
            + "{\"name\":\"b\",\"type\":[\"null\",\"string\"],\"default\":null}");

    @BeforeAll
    static void templates() throws IOException {
        var p = new SchemasProjection("bss", "test");
        List<SchemaFact> all = new ArrayList<>();
        DumpFixtures.records("/schemas-dump-bss-full.txt").forEach(r -> p.apply(r, NOW).forEach(kf -> all.add(kf.fact())));
        registeredTemplate = all.stream().filter(f -> f.getVersionRegistered() != null).findFirst().orElseThrow();
        softDeletedTemplate = all.stream().filter(f -> f.getVersionSoftDeleted() != null).findFirst().orElseThrow();
    }

    private static String rec(String fields) {
        return "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"c2\",\"fields\":[" + fields + "]}";
    }

    private static Instant t(long seconds) {
        return Instant.ofEpochSecond(1_800_000_000L + seconds);
    }

    private static EventHeader header(SchemaFact template, String id, Instant at) {
        return EventHeader.newBuilder(template.getHeader()).setEventId(id).setOccurredAt(at).build();
    }

    private static SchemaFact registered(int version, String schema, long at) {
        var v = VersionRegistered.newBuilder(registeredTemplate.getVersionRegistered()).setVersion(version)
                .setSchemaId(9000 + version).setSchemaText(schema).setContentFingerprint("fp-" + version).build();
        return SchemaFact.newBuilder(registeredTemplate).setSubjectName(S)
                .setHeader(header(registeredTemplate, "reg-" + version, t(at))).setVersionRegistered(v).build();
    }

    private static SchemaFact softDeleted(int version, long at) {
        var d = VersionRef.newBuilder(softDeletedTemplate.getVersionSoftDeleted()).setVersion(version)
                .setSchemaId(9000 + version).build();
        return SchemaFact.newBuilder(softDeletedTemplate).setSubjectName(S)
                .setHeader(header(softDeletedTemplate, "del-" + version, t(at))).setVersionSoftDeleted(d).build();
    }

    /** Un rollout de {@code version} que se completó en {@code at}. */
    private static RolloutCoverage completedAt(int version, long at) {
        return new RolloutCoverage() {
            public Optional<String> activeRollout(String subject, Instant when) {
                return Optional.empty();
            }

            public Optional<Completed> lastCompleted(String subject, Instant when) {
                return S.equals(subject) && !when.isBefore(t(at)) ? Optional.of(new Completed("r-v" + version, version))
                        : Optional.empty();
            }
        };
    }

    private static WireTimeline.Floors floor(int version) {
        return (subject, at) -> S.equals(subject) ? OptionalInt.of(version) : OptionalInt.empty();
    }

    private static List<SchemaAssessment> run(RolloutCoverage coverage, WireTimeline.Floors floors, SchemaFact... facts) {
        var engine = new AssessmentEngine("bss", "test", coverage, floors);
        List<SchemaAssessment> out = new ArrayList<>();
        for (SchemaFact f : facts) {
            out.addAll(engine.onFact(f, NOW.toEpochMilli()));
        }
        return out;
    }

    /** Las reglas de cambio que saltaron para la versión. */
    private static Set<String> rules(List<SchemaAssessment> out, int version) {
        return out.stream().filter(a -> a.getPolicyViolation() != null && a.getPolicyViolation().getVersion() != null
                        && a.getPolicyViolation().getVersion() == version)
                .map(a -> a.getPolicyViolation().getRuleId())
                .filter(r -> !r.equals("SUBJECT_WITHOUT_EXPLICIT_COMPAT")).collect(Collectors.toSet());
    }

    private static InUseComparison inUse(List<SchemaAssessment> out, int version) {
        return out.stream().filter(a -> a.getSchemaChangeClassified() != null
                        && a.getSchemaChangeClassified().getVersion() == version)
                .findFirst().orElseThrow().getSchemaChangeClassified().getVsInUse();
    }

    // ---- §8.2 y §8.4: la base -----------------------------------------------------------------

    @Test
    void sinBaseNiWireTodoComoAntes() {
        var out = run(RolloutCoverage.NONE, WireTimeline.Floors.NONE,
                registered(1, X_V1, 10), registered(2, X_V2, 20), registered(3, X_V3, 30));
        assertEquals(Set.of("UNANNOUNCED_BACKWARD_CHANGE"), rules(out, 2));
        assertEquals(Set.of("UNANNOUNCED_BACKWARD_CHANGE"), rules(out, 3), "la v3 inocente se denuncia: el caso del lab");
        var u = inUse(out, 3);
        assertEquals(InUseBasis.ALL_LIVE, u.getReaders().getBasis());
        assertEquals(List.of(1, 2), u.getReaders().getComparedWith());
        assertEquals(InUseBasis.ALL_LIVE, u.getData().getBasis());
        assertEquals(ChangeClassification.BACKWARD_ONLY, u.getChangeClass());
    }

    @Test
    void conElRolloutDeLaV2CompletadoLaV3SaleLimpia() {
        var out = run(completedAt(2, 25), WireTimeline.Floors.NONE,
                registered(1, X_V1, 10), registered(2, X_V2, 20), registered(3, X_V3, 30));
        assertEquals(Set.of(), rules(out, 3));
        var u = inUse(out, 3);
        assertEquals(ChangeClassification.FULL, u.getChangeClass());
        assertEquals(InUseBasis.COMPLETED_ROLLOUT, u.getReaders().getBasis());
        assertEquals(2, u.getReaders().getFromVersion());
        assertEquals("r-v2", u.getReaders().getRolloutId());
        assertEquals(List.of(2), u.getReaders().getComparedWith());
        assertEquals(List.of(1, 2), u.getData().getComparedWith(), "sin wire, los datos: todas las vivas");
        var c = out.stream().filter(a -> a.getSchemaChangeClassified() != null
                && a.getSchemaChangeClassified().getVersion() == 3).findFirst().orElseThrow().getSchemaChangeClassified();
        assertEquals(ChangeClassification.BACKWARD_ONLY, c.getVsLive().getChangeClass(), "vsLive se sigue publicando igual");
    }

    @Test
    void laBaseCuentaDesdeQueSeCompletaNoAntes() {
        var out = run(completedAt(2, 35), WireTimeline.Floors.NONE,
                registered(1, X_V1, 10), registered(2, X_V2, 20), registered(3, X_V3, 30));
        assertEquals(Set.of("UNANNOUNCED_BACKWARD_CHANGE"), rules(out, 3), "la v3 se registró antes del COMPLETED");
    }

    @Test
    void laBaseNoTapaAlosConsumidoresAtrasadosPorCambiosForward() {
        // base v2; v3 añade y obligatorio (FORWARD), v4 le da default, v5 lo quita: frente a la v4 es inocente, pero
        // un lector v3 (atrasado, legítimo en FORWARD) exige y
        String v3 = rec("{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"y\",\"type\":\"int\"}");
        String v4 = rec("{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"y\",\"type\":\"int\",\"default\":0}");
        var out = run(completedAt(2, 25), WireTimeline.Floors.NONE, registered(1, X_V1, 10), registered(2, X_V2, 20),
                registered(3, v3, 30), registered(4, v4, 40), registered(5, X_V2, 50));
        assertEquals(Set.of("UNANNOUNCED_BACKWARD_CHANGE"), rules(out, 5));
        assertEquals(List.of(2, 3, 4), inUse(out, 5).getReaders().getComparedWith());
    }

    // ---- §8.6: SOFT_DELETE_BYPASS -------------------------------------------------------------

    @Test
    void borrarLaV1SinRolloutCompletadoSigueSiendoUnAtajo() {
        var out = run(RolloutCoverage.NONE, WireTimeline.Floors.NONE, registered(1, X_V1, 10), registered(2, X_V2, 20),
                softDeleted(1, 25), registered(3, X_V3, 30));
        assertEquals(Set.of("SOFT_DELETE_BYPASS"), rules(out, 3));
    }

    @Test
    void borrarLaV1PorDebajoDeLaBaseEsLimpieza() {
        var out = run(completedAt(2, 22), WireTimeline.Floors.NONE, registered(1, X_V1, 10), registered(2, X_V2, 20),
                softDeleted(1, 25), registered(3, X_V3, 30));
        assertEquals(Set.of(), rules(out, 3));
    }

    // ---- §8.5: los datos -----------------------------------------------------------------------

    // v1 {id, name, fax:int}; v2 {id, name} con rollout completado; v3 quita name y reutiliza fax como texto
    private static final String F_V1 = rec("{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"},"
            + "{\"name\":\"fax\",\"type\":\"int\"}");
    private static final String F_V2 = rec("{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}");
    private static final String F_V3 = rec("{\"name\":\"id\",\"type\":\"string\"},"
            + "{\"name\":\"fax\",\"type\":\"string\",\"default\":\"\"}");

    private static List<SchemaAssessment> faxCase(WireTimeline.Floors floors) {
        return run(completedAt(2, 25), floors, registered(1, F_V1, 10), registered(2, F_V2, 20), registered(3, F_V3, 30));
    }

    @Test
    void conMensajesV1EnElTopicEsBreaking() {
        var out = faxCase(floor(1));
        assertEquals(Set.of("BREAKING_CHANGE"), rules(out, 3));
        var u = inUse(out, 3);
        assertEquals(InUseBasis.WIRE_FLOOR, u.getData().getBasis());
        assertEquals(List.of(1, 2), u.getData().getComparedWith());
        assertTrue(u.getData().getReasons().stream().anyMatch(r -> r.startsWith("v1")), u.getData().getReasons().toString());
    }

    @Test
    void siLosMensajesV1CaducaronSePuedeCoordinar() {
        var out = faxCase(floor(2));
        assertEquals(Set.of("UNANNOUNCED_BACKWARD_CHANGE"), rules(out, 3), "BACKWARD_ONLY: falta su rollout, nada más");
        var u = inUse(out, 3);
        assertEquals(ChangeClassification.BACKWARD_ONLY, u.getChangeClass());
        assertEquals(List.of(2), u.getData().getComparedWith());
        assertEquals(2, u.getData().getFromVersion());
    }

    @Test
    void sinDatosDelWireLosDatosSonTodasLasVivas() {
        var out = faxCase(WireTimeline.Floors.NONE);
        assertEquals(Set.of("BREAKING_CHANGE"), rules(out, 3), "lo prudente: como hoy");
        assertEquals(InUseBasis.ALL_LIVE, inUse(out, 3).getData().getBasis());
    }

    @Test
    void elDetalleDelAvisoDiceContraQueSeComparo() {
        var out = faxCase(floor(1));
        var details = out.stream().filter(a -> a.getPolicyViolation() != null
                && "BREAKING_CHANGE".equals(a.getPolicyViolation().getRuleId())).findFirst().orElseThrow()
                .getPolicyViolation().getDetails();
        assertEquals("base del rollout r-v2 desde la v2", details.get("readers"));
        assertEquals("suelo del wire desde la v1", details.get("data"));
        assertEquals("r-v2", details.get("baseRollout"));
        assertNotNull(details.get("dataComparedWith"));
    }
}
