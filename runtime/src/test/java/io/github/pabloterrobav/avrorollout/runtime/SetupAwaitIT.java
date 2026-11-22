package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import io.github.pabloterrobav.avrorollout.runtime.check.AwaitProcess;
import io.github.pabloterrobav.avrorollout.runtime.coordinator.CoordinatorProcess;
import io.github.pabloterrobav.avrorollout.runtime.setup.SetupProcess;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Los dos modos de Compose: {@code setup} (prepara un cluster, idempotente) y {@code await} (las comprobaciones). */
class SetupAwaitIT {

    static final String CLUSTER = "ita";
    static final String SUBJECT = CLUSTER + ".sales.offer.v1-value";
    static ProcessConfig cfg;

    @BeforeAll
    static void setUp() {
        System.setProperty("rollout.minNoticeBusinessDays", "0");
        cfg = LabContainers.cluster(CLUSTER);
    }

    @AfterAll
    static void tearDown() {
        System.clearProperty("rollout.minNoticeBusinessDays");
    }

    @Test
    void setupCreaLosSeisTopicsYEsIdempotente() throws Exception {
        SetupProcess.run(cfg, LabContainers.CONTRACTS); // segunda vez: ni error ni cambios

        try (Admin admin = LabContainers.admin()) {
            Set<String> mine = admin.listTopics().names().get().stream().filter(t -> t.startsWith(CLUSTER + "."))
                    .collect(Collectors.toSet());
            assertEquals(SetupProcess.FAMILIES.stream().map(f -> CLUSTER + ".platform." + f + ".v1")
                    .collect(Collectors.toSet()), mine);
        }
    }

    @Test
    void awaitDiceSiYNoSegunLoPublicado() {
        String release = Instant.now().plus(30, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS).toString();
        CoordinatorProcess.order(cfg, "request", new String[] {"subject=" + SUBJECT, "release=" + release,
                "owner=equipo-sales", "reason=prueba", "participants=billing-app,crm-sync", "by=ana"});

        assertTrue(AwaitProcess.run(cfg, "rollout", Map.of("subject", SUBJECT, "status", "APPROVED", "timeout", "10")));
        assertTrue(AwaitProcess.run(cfg, "rolloutevents",
                Map.of("subject", SUBJECT, "type", "PARTICIPANT_ADDED", "count", "2", "timeout", "10")));
        assertTrue(AwaitProcess.run(cfg, "rolloutevents", Map.of("participant", "crm-sync", "timeout", "10")));

        long t0 = System.nanoTime();
        assertFalse(AwaitProcess.run(cfg, "rollout", Map.of("subject", SUBJECT, "status", "COMPLETED", "timeout", "3")));
        assertFalse(AwaitProcess.run(cfg, "rolloutevents",
                Map.of("subject", SUBJECT, "type", "PARTICIPANT_ADDED", "count", "3", "timeout", "1")));
        assertTrue((System.nanoTime() - t0) / 1e9 < 30, "respeta el tiempo límite");
    }
}
