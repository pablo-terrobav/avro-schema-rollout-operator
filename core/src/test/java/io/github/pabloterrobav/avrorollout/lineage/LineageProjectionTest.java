package io.github.pabloterrobav.avrorollout.lineage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.lineagefacts.AttachVia;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.lineagefacts.LineageFactType;

class LineageProjectionTest {

    private static final Instant T = Instant.parse("2026-11-12T10:00:00Z");
    private static final String QUOTE = "bss.sales.quote.v1-value";
    private static final String ACCOUNT = "bss.customers.accountcreated.v1-value";
    private static final Set<String> TOPICS = Set.of("bss.sales.quote.v1.nimbus", "bss.sales.quote.v1.koala",
            "bss.customers.accountcreated.v1.nimbus", "bss.platform.schemafacts.v1", "_schemas", "otro-topic");

    private static LineageProjection projection() {
        return new LineageProjection("bss", "test");
    }

    private static Snapshot snap(List<Snapshot.Group> groups, List<Snapshot.Acl> acls,
                                 Map<String, List<Snapshot.Producer>> producers) {
        return new Snapshot(TOPICS, groups, acls, producers);
    }

    private static Snapshot groups(Snapshot.Group... g) {
        return snap(List.of(g), List.of(), Map.of());
    }

    private static Snapshot.Group active(String id, String... topics) {
        return new Snapshot.Group(id, "Stable", Set.of(topics), Set.of(topics));
    }

    private static Snapshot.Group dormant(String id, String... topics) {
        return new Snapshot.Group(id, "Empty", Set.of(), Set.of(topics));
    }

    private static List<LineageFactType> types(List<LineageFact> fs) {
        return fs.stream().map(f -> f.getHeader().getEventType()).toList();
    }

    // ---- consumidores --------------------------------------------------------------------------

    @Test
    void unGroupActivoSeEnlazaConElSubjectYSusTenants() {
        var out = projection().observe(groups(active("crm-sync", "bss.sales.quote.v1.nimbus", "bss.sales.quote.v1.koala")), T);
        assertEquals(1, out.size());
        var a = out.get(0).getConsumerGroupAttached();
        assertEquals(QUOTE, out.get(0).getSubjectName());
        assertEquals("crm-sync", a.getGroup());
        assertEquals(List.of("koala", "nimbus"), a.getTenants());
        assertEquals(AttachVia.ASSIGNMENT, a.getVia());
        assertEquals(0.95, a.getConfidence());
        assertEquals(2, a.getEvidence().size());
    }

    @Test
    void unGroupQueLeeVariosSubjectsGeneraUnHechoPorSubject() {
        var out = projection().observe(groups(active("crm-sync", "bss.sales.quote.v1.nimbus",
                "bss.customers.accountcreated.v1.nimbus")), T);
        assertEquals(List.of(ACCOUNT, QUOTE), out.stream().map(LineageFact::getSubjectName).toList());
    }

    @Test
    void losTopicsDeInfraestructuraYLosQueNoSiguenLaNomenclaturaSeIgnoran() {
        var out = projection().observe(groups(active("watcher", "bss.platform.schemafacts.v1", "_schemas", "otro-topic")), T);
        assertTrue(out.isEmpty());
    }

    @Test
    void unGroupDormidoSoloTieneOffsetsYMenosConfianza() {
        var out = projection().observe(groups(dormant("billing-app", "bss.sales.quote.v1.nimbus")), T);
        var a = out.get(0).getConsumerGroupAttached();
        assertEquals(AttachVia.COMMITTED_OFFSETS, a.getVia());
        assertEquals("Empty", a.getGroupState());
        assertEquals(0.70, a.getConfidence());
    }

    @Test
    void unaFotoIdenticaNoProduceNada() {
        var p = projection();
        var s = groups(active("crm-sync", "bss.sales.quote.v1.nimbus"), dormant("billing-app", "bss.sales.quote.v1.nimbus"));
        assertEquals(2, p.observe(s, T).size());
        assertTrue(p.observe(s, T.plusSeconds(5)).isEmpty());
    }

    @Test
    void cambiarDeVíaOdeTenantsVuelveAEmitirYElIdEsDistinto() {
        var p = projection();
        var first = p.observe(groups(dormant("billing-app", "bss.sales.quote.v1.nimbus")), T).get(0);
        var woke = p.observe(groups(active("billing-app", "bss.sales.quote.v1.nimbus")), T.plusSeconds(5)).get(0);
        assertEquals(AttachVia.ASSIGNMENT, woke.getConsumerGroupAttached().getVia());
        var more = p.observe(groups(active("billing-app", "bss.sales.quote.v1.nimbus", "bss.sales.quote.v1.koala")),
                T.plusSeconds(10)).get(0);
        assertEquals(List.of("koala", "nimbus"), more.getConsumerGroupAttached().getTenants());
        assertEquals(3, Set.of(first.getHeader().getEventId(), woke.getHeader().getEventId(),
                more.getHeader().getEventId()).size());
    }

    @Test
    void cuandoElGroupDesapareceSeDesenlaza() {
        var p = projection();
        p.observe(groups(dormant("billing-app", "bss.sales.quote.v1.nimbus")), T);
        assertEquals(Set.of("billing-app"), p.attachedGroups(QUOTE));
        var out = p.observe(groups(), T.plusSeconds(60));
        assertEquals(List.of(LineageFactType.CONSUMER_GROUP_DETACHED), types(out));
        assertEquals(Set.of(), p.attachedGroups(QUOTE));
        // y si vuelve, se vuelve a enlazar con un id nuevo
        var back = p.observe(groups(dormant("billing-app", "bss.sales.quote.v1.nimbus")), T.plusSeconds(120));
        assertEquals(List.of(LineageFactType.CONSUMER_GROUP_ATTACHED), types(back));
    }

    // ---- productores ---------------------------------------------------------------------------

    private static Snapshot.Acl prefix(String who, String r) {
        return new Snapshot.Acl(who, r, true);
    }

    @Test
    void unaAclDePrefijoSeExpandeAlSubjectYSusTenants() {
        var out = projection().observe(snap(List.of(), List.of(prefix("User:CN=app-sales-producer", "bss.sales.")),
                Map.of()), T);
        assertEquals(1, out.size());
        var e = out.get(0).getProducerEvidenceObserved();
        assertEquals(QUOTE, out.get(0).getSubjectName());
        assertEquals("User:CN=app-sales-producer", e.getIdentity());
        assertEquals(List.of("koala", "nimbus"), e.getTenants());
        assertEquals(0.5, e.getConfidence(), "una ACL es un productor potencial, no uno real");
    }

    @Test
    void unaAclLiteralYUnaDePlatformaSeTratanBien() {
        var out = projection().observe(snap(List.of(), List.of(
                new Snapshot.Acl("User:CN=app-customers", "bss.customers.accountcreated.v1.nimbus", false),
                prefix("User:CN=avro-watcher", "bss.platform."),
                new Snapshot.Acl("User:CN=otro", "bss.sales.quote.v1.nimbus", false)), Map.of()), T);
        assertEquals(List.of(ACCOUNT, QUOTE), out.stream().map(LineageFact::getSubjectName).toList());
        assertTrue(out.stream().noneMatch(f -> f.getProducerEvidenceObserved().getIdentity().contains("avro-watcher")));
    }

    @Test
    void describeProducersDaLaEscrituraRealSinIdentidad() {
        var p = projection();
        var s = snap(List.of(), List.of(), Map.of("bss.sales.quote.v1.nimbus",
                List.of(new Snapshot.Producer(4001, 0, 1_700_000_000_000L))));
        var out = p.observe(s, T);
        var e = out.get(0).getProducerEvidenceObserved();
        assertEquals("producerId:4001", e.getIdentity());
        assertEquals(0.8, e.getConfidence());
        assertTrue(e.getEvidence().get(0).getDetail().contains("última escritura"));
        assertTrue(p.observe(s, T.plusSeconds(1)).isEmpty());
        assertEquals(Set.of("producerId:4001 (DESCRIBE_PRODUCERS)"), p.producerEvidence(QUOTE));
    }

    @Test
    void laEvidenciaQueDesapareceSeRetira() {
        var p = projection();
        p.observe(snap(List.of(), List.of(prefix("User:CN=app", "bss.sales.")),
                Map.of("bss.sales.quote.v1.nimbus", List.of(new Snapshot.Producer(1, 0, 1L)))), T);
        var out = p.observe(snap(List.of(), List.of(), Map.of()), T.plusSeconds(1));
        assertEquals(List.of(LineageFactType.PRODUCER_EVIDENCE_WITHDRAWN, LineageFactType.PRODUCER_EVIDENCE_WITHDRAWN),
                types(out));
        assertEquals(Set.of(), p.producerEvidence(QUOTE));
    }

    // ---- fold y determinismo ------------------------------------------------------------------

    @Test
    void sembrarConLosHechosPublicadosRetomaDondeSeQuedo() {
        var s1 = snap(List.of(active("crm-sync", "bss.sales.quote.v1.nimbus"), dormant("billing-app", "bss.sales.quote.v1.nimbus")),
                List.of(prefix("User:CN=app", "bss.sales.")), Map.of());
        var p = projection();
        List<LineageFact> published = new ArrayList<>(p.observe(s1, T));
        assertTrue(published.size() >= 3);

        var restarted = projection();
        published.forEach(restarted::seed);
        assertEquals(p.attachedGroups(QUOTE), restarted.attachedGroups(QUOTE));
        assertEquals(p.producerEvidence(QUOTE), restarted.producerEvidence(QUOTE));
        assertTrue(restarted.observe(s1, T.plusSeconds(30)).isEmpty(), "tras reiniciar, la misma foto no emite nada");

        // y los ids siguientes continúan la secuencia: ninguno repite uno publicado
        var next = restarted.observe(groups(active("crm-sync", "bss.sales.quote.v1.nimbus", "bss.sales.quote.v1.koala")),
                T.plusSeconds(60));
        var old = published.stream().map(f -> f.getHeader().getEventId()).toList();
        assertTrue(next.stream().noneMatch(f -> old.contains(f.getHeader().getEventId())));
    }

    @Test
    void losEventIdSonDeterministas() {
        var s = groups(active("crm-sync", "bss.sales.quote.v1.nimbus"));
        assertEquals(projection().observe(s, T).get(0).getHeader().getEventId(),
                projection().observe(s, T.plusSeconds(99)).get(0).getHeader().getEventId());
    }

    @Test
    void laNomenclaturaDeTopics() {
        assertEquals("bss.sales.quote.v1-value", TopicNames.parse("bss", "bss.sales.quote.v1.nimbus").get().subjectName());
        assertEquals("nimbus", TopicNames.parse("bss", "bss.sales.quote.v1.nimbus").get().tenant());
        assertEquals("a.b", TopicNames.parse("bss", "bss.sales.quote.v1.a.b").get().tenant(), "el tenant puede llevar puntos");
        assertFalse(TopicNames.parse("bss", "cdr.sales.quote.v1.nimbus").isPresent(), "otro cluster");
        assertFalse(TopicNames.parse("bss", "bss.platform.facts.v1").isPresent());
        assertFalse(TopicNames.parse("bss", "bss.sales.quote.nimbus").isPresent(), "sin versión");
    }
}
