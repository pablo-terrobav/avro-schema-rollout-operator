package io.github.pabloterrobav.avrorollout.check;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import io.github.pabloterrobav.avrorollout.rollout.RolloutEngine;
import io.github.pabloterrobav.avrorollout.rollout.RolloutPolicy;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

class EventMatcherTest {

    static final Instant NOW = Instant.parse("2026-11-20T10:00:00Z");
    static final String S = "demo.sales.quote.v1-value";

    /** Eventos reales: los de una petición de rollout con dos participantes declarados. */
    static List<RolloutEvent> request() {
        return new RolloutEngine("demo", "test", new RolloutPolicy(0, false)).request(S, NOW.plusSeconds(86400),
                "equipo-sales", "quitar legacy", List.of("billing-app", "crm-sync"), List.of(), "ana", NOW);
    }

    @Test
    void subjectYTypeVanALaCabeceraYAlSubjectName() {
        RolloutEvent first = request().get(0);

        assertTrue(EventMatcher.matches(first, Map.of("subject", S, "type", "ROLLOUT_REQUESTED")));
        assertFalse(EventMatcher.matches(first, Map.of("subject", "otro.sales.quote.v1-value")));
        assertFalse(EventMatcher.matches(first, Map.of("type", "ROLLOUT_ANNOUNCED")));
    }

    @Test
    void cualquierOtraClaveEsUnCampoAnidadoSinSaberEnQueRanuraEsta() {
        var added = request().stream().filter(e -> e.getParticipantAdded() != null).toList();

        assertEquals(1, added.stream().filter(e -> EventMatcher.matches(e,
                Map.of("type", "PARTICIPANT_ADDED", "participant", "crm-sync", "source", "DECLARED_IN_REQUEST"))).count());
        assertTrue(added.stream().noneMatch(e -> EventMatcher.matches(e, Map.of("source", "OBSERVED"))));
    }

    @Test
    void enUnaListaBastaConQueLaContenga() {
        RolloutEvent first = request().get(0);

        assertTrue(EventMatcher.matches(first, Map.of("participants", "billing-app")));
        assertFalse(EventMatcher.matches(first, Map.of("participants", "nadie")));
    }

    @Test
    void unCampoQueNoExisteNoCumple() {
        assertFalse(EventMatcher.matches(request().get(0), Map.of("noExiste", "x")));
    }

    @Test
    void describeMuestraElTipoYLosCamposSimplesDeLaRanura() {
        String d = EventMatcher.describe(request().get(1));

        assertTrue(d.startsWith("PARTICIPANT_ADDED "), d);
        assertTrue(d.contains("participant=billing-app"), d);
    }

    @Test
    void describeOmiteLasHuellas() {
        var withFingerprint = new RolloutEngine("demo", "test", new RolloutPolicy(0, false)).request(S,
                NOW.plusSeconds(86400), "o", "r", List.of("a"), List.of(), "ana", NOW).get(0);
        withFingerprint.getRolloutRequested().setReason("sha256:abc");

        assertFalse(EventMatcher.describe(withFingerprint).contains("sha256"));
    }

    @Test
    void parseExigeClaveIgualValor() {
        assertEquals(Map.of("a", "1", "b", "x=y"), EventMatcher.parse(List.of("a=1", "b=x=y")));
        assertThrows(IllegalArgumentException.class, () -> EventMatcher.parse(List.of("suelto")));
    }
}
