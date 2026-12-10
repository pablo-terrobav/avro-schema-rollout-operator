package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import io.github.pabloterrobav.avrorollout.rollout.RolloutRejectedException;
import io.github.pabloterrobav.avrorollout.runtime.assessor.AssessorProcess;
import io.github.pabloterrobav.avrorollout.runtime.coordinator.CoordinatorProcess;
import io.github.pabloterrobav.avrorollout.runtime.notifier.NotifierProcess;
import io.github.pabloterrobav.avrorollout.runtime.watcher.WatcherProcess;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.notifications.NotificationEvent;
import platform.schemaecosystem.v1.notifications.NotificationEventType;
import platform.schemaecosystem.v1.rolloutevents.AckResult;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;

/**
 * Una excepción BACKWARD de principio a fin, con los procesos reales encadenados por Kafka (lo que hace
 * {@code experiments/11} y {@code 12}, pero comprobándose solo): el productor declara el rollout → ventana
 * FORWARD→BACKWARD→FORWARD con la v2 → Watcher → evaluador → coordinador (ANNOUNCED) → acks → READY → RELEASED →
 * COMPLETED → notificador (con un canal caído y su reintento). Cada proceso se relanza para comprobar que no duplica.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RolloutFlowIT {

    static final String CLUSTER = "itr";
    static final String SUBJECT = CLUSTER + ".sales.quote.v1-value";
    static final String V1 = """
            {"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"legacyNote","type":"string"}]}""";
    static final String V2 = """
            {"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"}]}""";
    /** Un lector que exige un campo obligatorio que la v2 no trae: no puede leerla. */
    static final String READER_KO = """
            {"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},
             {"name":"extra","type":"string"}]}""";

    /** El subject de D1 y D2 (fase 9): un rollout que vence. */
    static final String LATE = CLUSTER + ".sales.voucher.v1-value";

    static ProcessConfig cfg;
    static String rolloutId;
    static String lateRolloutId;

    @TempDir
    static Path tmp;

    @BeforeAll
    static void setUp() {
        System.setProperty("rollout.minNoticeBusinessDays", "0");
        cfg = LabContainers.cluster(CLUSTER);
        LabContainers.setCompatibility(SUBJECT, "FORWARD");
        LabContainers.register(SUBJECT, V1);
        WatcherProcess.publishOnce(cfg);
    }

    @AfterAll
    static void tearDown() {
        System.clearProperty("rollout.minNoticeBusinessDays");
        System.clearProperty("notify.outbox");
        System.clearProperty("notify.failRecipients");
        System.clearProperty("rollout.now");
    }

    @Test
    @Order(1)
    void elProductorDeclaraElRollout() {
        String release = Instant.now().plus(30, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS).toString();
        List<RolloutEvent> events = CoordinatorProcess.order(cfg, "request", new String[] {"subject=" + SUBJECT,
                "release=" + release, "owner=equipo-sales", "reason=quitar legacyNote",
                "participants=billing-app,crm-sync", "contacts=#sales", "by=ana"});

        rolloutId = events.get(0).getRolloutId();
        assertTrue(types().contains(RolloutEventType.ROLLOUT_REQUESTED), "" + types());
        int before = rollout().size();
        assertThrows(RolloutRejectedException.class, () -> CoordinatorProcess.order(cfg, "request", new String[] {
                "subject=" + SUBJECT, "release=" + release, "owner=x", "reason=y", "participants=z", "by=ana"}),
                "un segundo rollout del mismo subject se rechaza");
        assertEquals(before, rollout().size(), "una orden rechazada no publica nada");
    }

    @Test
    @Order(2)
    void laVentanaBackwardSeEvaluaYElCoordinadorAnuncia() {
        LabContainers.setCompatibility(SUBJECT, "BACKWARD");
        LabContainers.register(SUBJECT, V2);
        LabContainers.setCompatibility(SUBJECT, "FORWARD");
        WatcherProcess.publishOnce(cfg);

        AssessorProcess.run(cfg);
        List<SchemaAssessment> mine = assessments();
        assertTrue(mine.stream().anyMatch(a -> a.getHeader().getEventType() == AssessmentType.SCHEMA_CHANGE_CLASSIFIED
                && a.getSchemaChangeClassified().getVersion() == 2
                && a.getSchemaChangeClassified().getVsPrevious().getChangeClass().name().equals("BACKWARD_ONLY")),
                "v2 quita un campo obligatorio: BACKWARD_ONLY. " + mine);
        assertTrue(mine.stream().anyMatch(a -> a.getHeader().getEventType() == AssessmentType.COMPAT_WINDOW_CLOSED),
                "la ventana BACKWARD se cerró: " + mine);
        AssessorProcess.run(cfg);
        assertEquals(mine.size(), assessments().size(), "relanzar el evaluador no duplica");

        CoordinatorProcess.coordinate(cfg);
        assertTrue(types().contains(RolloutEventType.ROLLOUT_ANNOUNCED), "" + types());
        int before = rollout().size();
        CoordinatorProcess.coordinate(cfg);
        assertEquals(before, rollout().size(), "relanzar el coordinador no duplica");
    }

    @Test
    @Order(3)
    void acksReadyReleaseYComplete() throws Exception {
        Path ko = Files.writeString(tmp.resolve("reader-ko.avsc"), READER_KO);
        Path ok = Files.writeString(tmp.resolve("reader-ok.avsc"), V2);

        ack("billing-app", "verified", "reader=" + ko);
        ack("billing-app", "verified", "reader=" + ok);
        List<AckResult> results = rollout().stream().filter(e -> e.getConsumerAckEvaluated() != null)
                .map(e -> e.getConsumerAckEvaluated().getResult()).toList();
        assertEquals(List.of(AckResult.REJECTED, AckResult.ACCEPTED), results, "el coordinador comprueba el lector");

        assertThrows(RolloutRejectedException.class, () -> order("released"), "release antes de READY");
        ack("crm-sync", "declared");
        assertTrue(types().contains(RolloutEventType.ROLLOUT_READY), "" + types());

        order("released");
        order("complete");
        assertTrue(types().containsAll(List.of(RolloutEventType.ROLLOUT_RELEASED, RolloutEventType.ROLLOUT_COMPLETED)),
                "" + types());
    }

    @Test
    @Order(4)
    void elNotificadorEntregaReintentaYNoRepite() {
        Path outbox = tmp.resolve("outbox");
        System.setProperty("notify.outbox", outbox.toString());
        System.setProperty("notify.failRecipients", "crm-sync");

        NotifierProcess.run(cfg);
        assertTrue(Files.exists(outbox.resolve("billing-app.log")), "billing-app recibe sus avisos");
        assertFalse(Files.exists(outbox.resolve("crm-sync.log")), "el canal de crm-sync está caído");
        assertTrue(notificationTypes().contains(NotificationEventType.NOTIFICATION_FAILED));

        System.clearProperty("notify.failRecipients");
        NotifierProcess.run(cfg);
        assertTrue(Files.exists(outbox.resolve("crm-sync.log")), "se reintenta al volver el canal");

        int before = notifications().size();
        NotifierProcess.run(cfg);
        assertEquals(before, notifications().size(), "lo entregado no se repite");
    }

    /** D1 (fase 9): un rollout que llega a su fecha D sin estar listo pasa a OVERDUE, con el reloj simulado. */
    @Test
    @Order(5)
    void conElRelojSimuladoUnRolloutVencePasaAOverdue() {
        LabContainers.setCompatibility(LATE, "FORWARD");
        LabContainers.register(LATE, V1);
        WatcherProcess.publishOnce(cfg);
        Instant release = Instant.now().plus(1, ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS);
        lateRolloutId = CoordinatorProcess.order(cfg, "request", new String[] {"subject=" + LATE,
                "release=" + release, "owner=equipo-sales", "reason=quitar legacyNote", "participants=crm-sync",
                "by=ana"}).get(0).getRolloutId();
        LabContainers.setCompatibility(LATE, "BACKWARD");
        LabContainers.register(LATE, V2);
        LabContainers.setCompatibility(LATE, "FORWARD");
        WatcherProcess.publishOnce(cfg);
        AssessorProcess.run(cfg);
        CoordinatorProcess.coordinate(cfg);
        assertTrue(typesOf(lateRolloutId).contains(RolloutEventType.ROLLOUT_ANNOUNCED), "" + typesOf(lateRolloutId));

        CoordinatorProcess.coordinate(cfg); // hoy: aún no vence
        assertFalse(typesOf(lateRolloutId).contains(RolloutEventType.ROLLOUT_OVERDUE), "antes de D no vence");

        System.setProperty("rollout.now", release.plus(1, ChronoUnit.MINUTES).toString());
        try {
            CoordinatorProcess.coordinate(cfg);
            CoordinatorProcess.coordinate(cfg);
        } finally {
            System.clearProperty("rollout.now");
        }
        List<RolloutEvent> overdue = rollout().stream().filter(e -> lateRolloutId.equals(e.getRolloutId())
                && e.getHeader().getEventType() == RolloutEventType.ROLLOUT_OVERDUE).toList();
        assertEquals(1, overdue.size(), "vence una sola vez aunque el coordinador pase dos veces: " + overdue);
        assertEquals(release, overdue.get(0).getRolloutOverdue().getReleaseDate());
        assertEquals(List.of("crm-sync"), overdue.get(0).getRolloutOverdue().getPending());
    }

    /** D2 (fase 9): con el canal caído, el notificador lo intenta 3 veces y deja la notificación en FAILED. */
    @Test
    @Order(6)
    void conElCanalCaidoSeAgotanLosReintentos() {
        System.setProperty("notify.outbox", tmp.resolve("outbox").toString());
        System.setProperty("notify.failRecipients", "crm-sync");
        for (int i = 0; i < 4; i++) { // una vuelta más que intentos
            NotifierProcess.run(cfg);
        }
        System.clearProperty("notify.failRecipients");
        NotifierProcess.run(cfg); // el canal vuelve, pero ya se agotaron: no se reintenta

        List<NotificationEvent> mine = notifications().stream().filter(n -> lateRolloutId.equals(n.getRolloutId()))
                .toList();
        List<String> toCrm = mine.stream().filter(n -> n.getNotificationRequested() != null
                && n.getNotificationRequested().getRecipient().equals("crm-sync"))
                .map(NotificationEvent::getNotificationId).toList();
        assertFalse(toCrm.isEmpty(), "crm-sync tiene avisos de este rollout: " + mine);
        for (String id : toCrm) {
            List<Integer> attempts = mine.stream().filter(n -> id.equals(n.getNotificationId())
                    && n.getNotificationFailed() != null).map(n -> n.getNotificationFailed().getAttempt()).toList();
            assertEquals(List.of(1, 2, 3), attempts, "tres intentos fallidos de " + id);
            assertFalse(mine.stream().anyMatch(n -> id.equals(n.getNotificationId())
                    && n.getNotificationDelivered() != null), "ni se entrega después: " + id);
        }
    }

    // ---- ayudas --------------------------------------------------------------------------------------

    static List<RolloutEventType> typesOf(String id) {
        return rollout().stream().filter(e -> id.equals(e.getRolloutId())).map(e -> e.getHeader().getEventType())
                .toList();
    }

    static void ack(String participant, String type, String... extra) {
        String[] base = {"id=" + rolloutId, "participant=" + participant, "type=" + type, "by=" + participant};
        String[] all = java.util.stream.Stream.concat(java.util.Arrays.stream(base), java.util.Arrays.stream(extra))
                .toArray(String[]::new);
        CoordinatorProcess.order(cfg, "ack", all);
    }

    static void order(String command) {
        CoordinatorProcess.order(cfg, command, new String[] {"id=" + rolloutId, "by=ana"});
    }

    static List<RolloutEvent> rollout() {
        return LabContainers.readAll(cfg, cfg.rolloutEventsTopic(), Clients::rolloutConsumer).stream()
                .sorted(java.util.Comparator.comparingLong(e -> e.getHeader().getObservedAt().toEpochMilli())).toList();
    }

    static List<RolloutEventType> types() {
        return rollout().stream().map(e -> e.getHeader().getEventType()).toList();
    }

    static List<SchemaAssessment> assessments() {
        return LabContainers.readAll(cfg, cfg.assessmentsTopic(), Clients::assessmentsConsumer).stream()
                .filter(a -> SUBJECT.equals(a.getSubjectName())).toList();
    }

    static List<NotificationEvent> notifications() {
        return LabContainers.readAll(cfg, cfg.notificationsTopic(), Clients::notificationConsumer);
    }

    static List<NotificationEventType> notificationTypes() {
        return notifications().stream().map(e -> e.getHeader().getEventType()).toList();
    }
}
