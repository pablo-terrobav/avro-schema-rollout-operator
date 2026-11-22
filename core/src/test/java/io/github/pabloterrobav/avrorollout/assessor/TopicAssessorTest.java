package io.github.pabloterrobav.avrorollout.assessor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import io.github.pabloterrobav.avrorollout.lineage.LineageProjection;
import io.github.pabloterrobav.avrorollout.lineage.Snapshot;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage;
import io.github.pabloterrobav.avrorollout.topics.TopicProjection;
import io.github.pabloterrobav.avrorollout.topics.TopicProjection.TopicInfo;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.topicfacts.TopicFact;

class TopicAssessorTest {

    private static final Instant T = Instant.parse("2026-11-12T10:00:00Z");
    private static final String NIMBUS = "bss.sales.quote.v1.nimbus";
    private static final String KOALA = "bss.sales.quote.v1.koala";
    private static final RolloutCoverage OPEN = (s, at) -> Optional.of("r1");

    private static TopicAssessor assessor(RolloutCoverage c) {
        return new TopicAssessor("bss", "test", c);
    }

    private static Map<String, TopicInfo> snap(String... topics) {
        var m = new java.util.HashMap<String, TopicInfo>();
        for (String t : topics) {
            m.put(t, new TopicInfo(1, 1, Map.of()));
        }
        return m;
    }

    private static List<String> rules(List<SchemaAssessment> as) {
        return as.stream().map(a -> a.getPolicyViolation().getRuleId()).toList();
    }

    private static List<SchemaAssessment> judge(TopicAssessor a, List<TopicFact> fs) {
        return fs.stream().flatMap(f -> a.onTopicFact(f, 0).stream()).toList();
    }

    @Test
    void unTenantNuevoConRolloutAbiertoSeSenalaPeroLaFotoInicialNo() {
        var p = new TopicProjection("bss", "t");
        var a = assessor(OPEN);
        var first = p.observe(snap(NIMBUS), T);
        assertTrue(judge(a, first).isEmpty(), "baseline: ya existía");
        first.forEach(p::seed);
        var nuevo = judge(a, p.observe(snap(NIMBUS, KOALA), T.plusSeconds(5)));
        assertEquals(List.of("TENANT_ADDED_DURING_ROLLOUT"), rules(nuevo));
        assertEquals("koala", nuevo.get(0).getPolicyViolation().getDetails().get("tenant"));
        var sinRollout = assessor(RolloutCoverage.NONE);
        var p2 = new TopicProjection("bss", "t");
        p2.observe(snap(NIMBUS), T).forEach(p2::seed);
        assertTrue(judge(sinRollout, p2.observe(snap(NIMBUS, KOALA), T.plusSeconds(5))).isEmpty());
    }

    @Test
    void borrarUnTopicConGroupsVinculadosAEseTenantEsUnAviso() {
        var topics = new TopicProjection("bss", "t");
        var lineage = new LineageProjection("bss", "t");
        var a = assessor(RolloutCoverage.NONE);
        var created = topics.observe(snap(NIMBUS, KOALA), T);
        topics.observe(snap(NIMBUS, KOALA), T).forEach(f -> { });
        Snapshot s = new Snapshot(java.util.Set.of(NIMBUS, KOALA),
                List.of(new Snapshot.Group("crm-sync", "Stable", java.util.Set.of(NIMBUS), java.util.Set.of(NIMBUS))),
                List.of(), Map.of());
        for (LineageFact f : lineage.observe(s, T)) {
            a.onLineageFact(f);
        }
        var deletedNimbus = topics.observe(snap(KOALA), T.plusSeconds(5));
        var out = judge(a, deletedNimbus);
        assertEquals(List.of("TOPIC_DELETED_WITH_CONSUMERS"), rules(out));
        assertEquals("crm-sync", out.get(0).getPolicyViolation().getDetails().get("groups"));
        assertTrue(!created.isEmpty());
    }

    @Test
    void borrarUnTopicSinConsumidoresDeEseTenantNoGeneraNada() {
        var topics = new TopicProjection("bss", "t");
        var a = assessor(RolloutCoverage.NONE);
        topics.observe(snap(NIMBUS, KOALA), T);
        assertTrue(judge(a, topics.observe(snap(KOALA), T.plusSeconds(5))).isEmpty());
    }

    @Test
    void laRetencionInfinitaSeSenalaAlCrearYAlCambiar() {
        var topics = new TopicProjection("bss", "t");
        var a = assessor(RolloutCoverage.NONE);
        var c = topics.observe(Map.of(NIMBUS, new TopicInfo(1, 1, Map.of("retention.ms", "-1"))), T);
        assertEquals(List.of("UNBOUNDED_RETENTION"), rules(judge(a, c)));
        var topics2 = new TopicProjection("bss", "t");
        topics2.observe(Map.of(NIMBUS, new TopicInfo(1, 1, Map.of("retention.ms", "1000"))), T);
        var ch = topics2.observe(Map.of(NIMBUS, new TopicInfo(1, 1, Map.of("retention.ms", "-1"))), T.plusSeconds(5));
        assertEquals(List.of("UNBOUNDED_RETENTION"), rules(judge(a, ch)));
        var ok = topics2.observe(Map.of(NIMBUS, new TopicInfo(1, 1, Map.of("retention.ms", "5000"))), T.plusSeconds(9));
        assertTrue(judge(a, ok).isEmpty());
    }

    @Test
    void mismosHechosMismosJuiciosConIdsDeterministas() {
        var topics = new TopicProjection("bss", "t");
        var fs = topics.observe(Map.of(NIMBUS, new TopicInfo(1, 1, Map.of("retention.ms", "-1"))), T);
        var x = judge(assessor(RolloutCoverage.NONE), fs);
        var y = judge(assessor(RolloutCoverage.NONE), fs);
        assertEquals(x.get(0).getHeader().getEventId(), y.get(0).getHeader().getEventId());
    }
}
