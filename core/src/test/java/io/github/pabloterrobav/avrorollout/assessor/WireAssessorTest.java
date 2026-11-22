package io.github.pabloterrobav.avrorollout.assessor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.TopicSample;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.VersionRef;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.ChangeClassification;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;

class WireAssessorTest {

    private static final String SUBJECT = "bss.sales.quote.v1-value";
    private static final String TOPIC = "bss.sales.quote.v1.nimbus";
    private static final Instant NOW = Instant.parse("2026-11-12T10:00:00Z");
    private static final java.util.Map<String, java.util.Map<Integer, VersionRef>> IDS = java.util.Map.of(SUBJECT,
            java.util.Map.of(10, new VersionRef(1, "a"), 11, new VersionRef(2, "b"), 12, new VersionRef(3, "c")));

    /** v2 es BACKWARD_ONLY; el resto, FULL. */
    private static final WireAssessor.VersionClasses CLASSES = (s, v) -> Optional.of(
            v == 2 ? ChangeClassification.BACKWARD_ONLY : ChangeClassification.FULL);

    private static List<LineageFact> facts(WireProjection p, boolean exhaustive, Object... idTs) {
        var m = new java.util.HashMap<Integer, Long>();
        for (int i = 0; i < idTs.length; i += 2) {
            m.put((Integer) idTs[i], (Long) idTs[i + 1]);
        }
        return p.observe(java.util.Map.of(TOPIC, new TopicSample(m, exhaustive)), IDS, NOW);
    }

    private static List<SchemaAssessment> judge(WireAssessor w, List<LineageFact> fs) {
        return fs.stream().flatMap(f -> w.onLineageFact(f, 0).stream()).toList();
    }

    private static long count(List<SchemaAssessment> as, AssessmentType t) {
        return as.stream().filter(a -> a.getHeader().getEventType() == t).count();
    }

    @Test
    void unaVersionBackwardOnlyEnElWireSinRolloutListoEsUsoPrematuro() {
        var w = new WireAssessor("bss", "test", CLASSES, RolloutCoverage.NONE);
        var out = judge(w, facts(new WireProjection("bss", "t"), true, 11, 2000L));
        var v = out.stream().filter(a -> a.getPolicyViolation() != null).findFirst().orElseThrow();
        assertEquals("PREMATURE_SCHEMA_USE", v.getPolicyViolation().getRuleId());
        assertEquals(2, v.getPolicyViolation().getVersion());
        assertEquals("CRITICAL", v.getPolicyViolation().getSeverity().name());
    }

    @Test
    void conUnRolloutEnReadyEseInstanteElUsoEsLegitimo() {
        RolloutCoverage ready = new RolloutCoverage() {
            public Optional<String> activeRollout(String s, Instant at) {
                return Optional.of("r1");
            }

            public Optional<String> readyRollout(String s, int v, Instant at) {
                return at.toEpochMilli() >= 1500 ? Optional.of("r1") : Optional.empty();
            }
        };
        var w = new WireAssessor("bss", "test", CLASSES, ready);
        assertEquals(0, count(judge(w, facts(new WireProjection("bss", "t"), true, 11, 2000L)), AssessmentType.POLICY_VIOLATION_DETECTED));
        var w2 = new WireAssessor("bss", "test", CLASSES, ready);
        assertEquals(1, count(judge(w2, facts(new WireProjection("bss", "t"), true, 11, 1000L)), AssessmentType.POLICY_VIOLATION_DETECTED),
                "antes de READY sigue siendo prematuro");
    }

    @Test
    void unaVersionFullNuncaEsUsoPrematuro() {
        var w = new WireAssessor("bss", "test", CLASSES, RolloutCoverage.NONE);
        assertEquals(0, count(judge(w, facts(new WireProjection("bss", "t"), true, 10, 1000L)), AssessmentType.POLICY_VIOLATION_DETECTED));
    }

    @Test
    void elSueloSeInicializaSubeAlRetirarYBajaSiReapareceUnaVersionAntigua() {
        var proj = new WireProjection("bss", "t");
        var w = new WireAssessor("bss", "test", CLASSES, RolloutCoverage.NONE);
        var first = judge(w, facts(proj, true, 10, 1000L, 12, 3000L));
        var f1 = first.stream().filter(a -> a.getSubjectFloorChanged() != null).toList();
        assertEquals(1, f1.size(), "dos ids, un solo cambio de suelo: de nada a v1");
        assertEquals("FIRST_OBSERVATION", f1.get(0).getSubjectFloorChanged().getReason());
        assertEquals(1, f1.get(0).getSubjectFloorChanged().getNewFloor());
        var retired = judge(w, facts(proj, true, 12, 3000L));
        var f2 = retired.stream().filter(a -> a.getSubjectFloorChanged() != null).findFirst().orElseThrow();
        assertEquals("RETIRED_FROM_WIRE", f2.getSubjectFloorChanged().getReason());
        assertEquals(1, f2.getSubjectFloorChanged().getPreviousFloor());
        assertEquals(3, f2.getSubjectFloorChanged().getNewFloor());
        var back = judge(w, facts(proj, true, 10, 5000L, 12, 3000L));
        var f3 = back.stream().filter(a -> a.getSubjectFloorChanged() != null).findFirst().orElseThrow();
        assertEquals("VERSION_APPEARED", f3.getSubjectFloorChanged().getReason());
        assertEquals(1, f3.getSubjectFloorChanged().getNewFloor());
    }

    @Test
    void unIdHuerfanoNoCuentaParaElSuelo() {
        var w = new WireAssessor("bss", "test", CLASSES, RolloutCoverage.NONE);
        var out = judge(w, facts(new WireProjection("bss", "t"), true, 99, 1000L));
        assertTrue(out.isEmpty());
    }

    @Test
    void mismosHechosMismosJuiciosConIdsDeterministas() {
        var fs = facts(new WireProjection("bss", "t"), true, 11, 2000L);
        var a = judge(new WireAssessor("bss", "test", CLASSES, RolloutCoverage.NONE), fs);
        var b = judge(new WireAssessor("bss", "test", CLASSES, RolloutCoverage.NONE), fs);
        assertEquals(a.stream().map(x -> x.getHeader().getEventId()).toList(), b.stream().map(x -> x.getHeader().getEventId()).toList());
        assertEquals(2, a.size());
    }

    @Test
    void elUsoPrematuroLlevaLosGroupsVinculadosAEseTenant() {
        var w = new WireAssessor("bss", "test", CLASSES, RolloutCoverage.NONE);
        var lineage = new io.github.pabloterrobav.avrorollout.lineage.LineageProjection("bss", "t");
        var snap = new io.github.pabloterrobav.avrorollout.lineage.Snapshot(java.util.Set.of(TOPIC, "bss.sales.quote.v1.koala"),
                List.of(new io.github.pabloterrobav.avrorollout.lineage.Snapshot.Group("crm-sync", "Stable", java.util.Set.of(TOPIC), java.util.Set.of(TOPIC)),
                        new io.github.pabloterrobav.avrorollout.lineage.Snapshot.Group("otro", "Stable", java.util.Set.of("bss.sales.quote.v1.koala"),
                                java.util.Set.of("bss.sales.quote.v1.koala"))),
                List.of(), java.util.Map.of());
        lineage.observe(snap, NOW).forEach(f -> w.onLineageFact(f, 0));
        var out = judge(w, facts(new WireProjection("bss", "t"), true, 11, 2000L));
        var v = out.stream().filter(a -> a.getPolicyViolation() != null).findFirst().orElseThrow();
        assertEquals("crm-sync", v.getPolicyViolation().getDetails().get("groups"), "solo los del tenant afectado");
    }
}
