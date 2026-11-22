package io.github.pabloterrobav.avrorollout.notify;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.assessor.AssessmentEngine;
import io.github.pabloterrobav.avrorollout.assessor.DumpFixturesAccess;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.rollout.GroupHealth;
import io.github.pabloterrobav.avrorollout.rollout.RolloutEngine;
import io.github.pabloterrobav.avrorollout.rollout.RolloutPolicy;
import io.github.pabloterrobav.avrorollout.watcher.SchemasProjection;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.notifications.NotificationEvent;
import platform.schemaecosystem.v1.notifications.NotificationEventType;
import platform.schemaecosystem.v1.notifications.RecipientKind;
import platform.schemaecosystem.v1.rolloutevents.AckType;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

/** Notificaciones sobre un rollout real (el escenario 02 del lab: ventana BACKWARD de accountcreated). */
class NotificationsTest {

    private static final String SUBJECT = "bss.customers.accountcreated.v1-value";
    private static final Instant T0 = Instant.parse("2026-11-09T09:00:00Z");
    private static final Instant D = Instant.parse("2026-12-15T09:00:00Z");
    private static final String V2 =
            "{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}";
    private static final String KO =
            "{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"x\",\"type\":\"string\"}]}";

    private final RolloutEngine engine = new RolloutEngine("bss", "test", new RolloutPolicy(0, false));
    private final List<RolloutEvent> log = new ArrayList<>();

    private String announce() throws IOException {
        log.addAll(engine.request(SUBJECT, D, "equipo-customers", "quitar email", List.of("billing-app", "crm-sync"),
                List.of(), "ana", T0));
        String id = log.get(0).getRolloutId();
        SchemasProjection p = new SchemasProjection("bss", "test");
        AssessmentEngine ae = new AssessmentEngine("bss", "test");
        for (var r : DumpFixturesAccess.records("/schemas-dump-bss-full.txt")) {
            for (var kf : p.apply(r, T0)) {
                for (var a : ae.onFact(kf.fact(), T0.toEpochMilli())) {
                    log.addAll(engine.onAssessment(a, T0));
                }
            }
        }
        return id;
    }

    private static List<Existing> live() {
        return List.of(new Existing(2, new Schema.Parser().parse(V2)));
    }

    /** Pasa el log por el planificador, evento a evento, con el estado justo después de cada uno. */
    private List<NotificationRequest> plan() {
        var replay = new RolloutEngine("bss", "test", new RolloutPolicy(0, false));
        var planner = new NotificationPlanner("bss");
        List<NotificationRequest> out = new ArrayList<>();
        for (RolloutEvent e : log) {
            replay.apply(e);
            out.addAll(planner.plan(e, replay.state(e.getRolloutId())));
        }
        return out;
    }

    private static List<String> to(List<NotificationRequest> rs, String template) {
        return rs.stream().filter(r -> r.template().equals(template)).map(NotificationRequest::recipient).toList();
    }

    @Test
    void elAnuncioAvisaATodosLosParticipantesYSoloAEllos() throws IOException {
        announce();
        var rs = plan();
        assertEquals(List.of("billing-app", "crm-sync"), to(rs, "ANNOUNCED"));
        assertTrue(rs.stream().allMatch(r -> r.kind() == RecipientKind.PARTICIPANT));
    }

    @Test
    void unAckRechazadoAvisaAlProductorYAlParticipanteConLosMotivos() throws IOException {
        String id = announce();
        log.addAll(engine.submitAck(id, "billing-app", AckType.VERIFIED, KO, null, "bea", live(), T0));
        log.addAll(engine.submitAck(id, "billing-app", AckType.VERIFIED, V2, null, "bea", live(), T0.plusSeconds(1)));
        var rs = plan();
        assertEquals(List.of("equipo-customers", "equipo-customers"), to(rs, "PROGRESS"));
        var rejected = rs.stream().filter(r -> r.template().equals("ACK_REJECTED")).toList();
        assertEquals(1, rejected.size());
        assertEquals("billing-app", rejected.get(0).recipient());
        assertTrue(rejected.get(0).params().get("reasons").contains("v2"));
        var progress = rs.stream().filter(r -> r.template().equals("PROGRESS")).toList();
        assertEquals("0/2", progress.get(0).params().get("progress"));
        assertEquals("1/2", progress.get(1).params().get("progress"));
    }

    @Test
    void readyOverdueExtendedYCierreAvisanALosQueCorresponde() throws IOException {
        String id = announce();
        log.addAll(engine.tick(D));
        log.addAll(engine.extend(id, D.plusSeconds(86400 * 7), "ana", "piden tiempo", D));
        log.addAll(engine.submitAck(id, "billing-app", AckType.DECLARED, null, null, "b", live(), D));
        log.addAll(engine.submitAck(id, "crm-sync", AckType.DECLARED, null, null, "c", live(), D));
        log.addAll(engine.reportReleased(id, "ana", D));
        log.addAll(engine.complete(id, "ana", D));
        var rs = plan();
        assertEquals(List.of("equipo-customers", NotificationPlanner.GOVERNANCE, "billing-app", "crm-sync"),
                to(rs, "OVERDUE"));
        assertEquals(List.of("billing-app", "crm-sync"), to(rs, "EXTENDED"));
        assertEquals(List.of("equipo-customers"), to(rs, "READY"));
        assertEquals(List.of("billing-app", "crm-sync"), to(rs, "RELEASED"));
        assertEquals(List.of("equipo-customers", "billing-app", "crm-sync"), to(rs, "COMPLETED"));
    }

    @Test
    void cancelarTrasAnunciarIndicaElSoftDeleteYAvisaATodos() throws IOException {
        String id = announce();
        log.addAll(engine.cancel(id, "ana", "se retrasa", T0));
        var rs = plan();
        assertEquals(List.of("equipo-customers", "billing-app", "crm-sync"), to(rs, "CANCELLED"));
        assertEquals("2", rs.stream().filter(r -> r.template().equals("CANCELLED")).findFirst().get()
                .params().get("softDeleteVersion"));
    }

    // ---- recordatorios --------------------------------------------------------------------------

    @Test
    void losRecordatoriosSalenPorHitoSoloAPendientesYUnaVezPorFecha() throws IOException {
        String id = announce();
        var planner = new NotificationPlanner("bss");
        var s = engine.state(id);
        assertTrue(planner.reminders(s, D.minusSeconds(86400 * 8)).isEmpty(), "aún falta más de una semana");
        var d7 = planner.reminders(s, D.minusSeconds(86400 * 6));
        assertEquals("D-7", d7.get(0).params().get("threshold"));
        assertEquals(2, d7.size());
        assertEquals("D-3", planner.reminders(s, D.minusSeconds(86400 * 2)).get(0).params().get("threshold"));
        var d1 = planner.reminders(s, D.minusSeconds(3600 * 12));
        assertEquals("D-1", d1.get(0).params().get("threshold"));
        assertEquals("1", d1.get(0).params().get("daysLeft"));
        // determinista, y distinto entre hitos
        assertEquals(d1.get(0).notificationId(), planner.reminders(s, D.minusSeconds(3600 * 10)).get(0).notificationId());
        assertFalse(d1.get(0).notificationId().equals(d7.get(0).notificationId()));

        engine.submitAck(id, "billing-app", AckType.DECLARED, null, null, "b", live(), T0);
        assertEquals(List.of("crm-sync"), planner.reminders(s, D.minusSeconds(3600 * 12)).stream()
                .map(NotificationRequest::recipient).toList(), "billing-app ya confirmó");
        engine.submitAck(id, "crm-sync", AckType.DECLARED, null, null, "c", live(), T0);
        assertTrue(planner.reminders(s, D.minusSeconds(3600 * 12)).isEmpty(), "en READY no se recuerda nada");
    }

    @Test
    void alAmpliarElPlazoLosRecordatoriosSonNuevos() throws IOException {
        String id = announce();
        var planner = new NotificationPlanner("bss");
        String before = planner.reminders(engine.state(id), D.minusSeconds(3600 * 12)).get(0).notificationId();
        engine.extend(id, D.plusSeconds(86400 * 10), "ana", "x", T0);
        String after = planner.reminders(engine.state(id), D.plusSeconds(86400 * 10).minusSeconds(3600 * 12))
                .get(0).notificationId();
        assertFalse(before.equals(after));
    }

    // ---- ciclo de vida y reintentos ----------------------------------------------------------------

    private static final class FakeChannel implements Channel {
        final Set<String> down = new HashSet<>();
        final List<String> delivered = new ArrayList<>();

        public String name() {
            return "fake";
        }

        public String deliver(String recipient, String title, String text) throws Exception {
            if (down.contains(recipient)) {
                throw new java.io.IOException("caído");
            }
            delivered.add(recipient + "|" + title);
            return "fake://" + recipient;
        }
    }

    @Test
    void elCicloRequestedRenderedDeliveredYNoReentrega() throws IOException {
        announce();
        var ch = new FakeChannel();
        var n = new Notifier("bss", "test", ch, 3);
        var wanted = plan();
        Map<String, Notifier.Known> known = new java.util.HashMap<>();
        var events = n.process(wanted, known, T0);
        assertEquals(wanted.size() * 3, events.size(), "REQUESTED + RENDERED + DELIVERED por notificación");
        assertEquals(wanted.size(), ch.delivered.size());
        assertTrue(events.stream().anyMatch(e -> e.getNotificationRendered() != null
                && e.getNotificationRendered().getRenderedBy().name().equals("TEMPLATE")));

        var again = n.process(wanted, Notifier.fold(events), T0.plusSeconds(60));
        assertTrue(again.isEmpty(), "idempotente: no repite nada ni reentrega");
        assertEquals(wanted.size(), ch.delivered.size());
    }

    @Test
    void unCanalCaidoDejaFailedYSeReintentaSinVolverARenderizar() throws IOException {
        announce();
        var ch = new FakeChannel();
        ch.down.add("crm-sync");
        var n = new Notifier("bss", "test", ch, 2);
        var wanted = plan();
        var first = n.process(wanted, new java.util.HashMap<>(), T0);
        var failed = first.stream().filter(e -> e.getHeader().getEventType() == NotificationEventType.NOTIFICATION_FAILED).toList();
        assertEquals(1, failed.size());
        assertEquals(1, failed.get(0).getNotificationFailed().getAttempt());

        ch.down.clear(); // el canal vuelve
        var second = n.process(wanted, Notifier.fold(first), T0.plusSeconds(60));
        assertEquals(List.of(NotificationEventType.NOTIFICATION_DELIVERED),
                second.stream().map(e -> e.getHeader().getEventType()).toList(),
                "solo la entrega: ya estaba pedida y redactada");
        assertEquals(2, second.get(0).getNotificationDelivered().getAttempt());
    }

    @Test
    void agotadosLosReintentosSeDejaDeInsistir() throws IOException {
        announce();
        var ch = new FakeChannel();
        ch.down.add("crm-sync");
        var n = new Notifier("bss", "test", ch, 2);
        var wanted = plan();
        List<NotificationEvent> all = new ArrayList<>(n.process(wanted, new java.util.HashMap<>(), T0));
        all.addAll(n.process(wanted, Notifier.fold(all), T0.plusSeconds(1)));
        var third = n.process(wanted, Notifier.fold(all), T0.plusSeconds(2));
        assertTrue(third.isEmpty(), "tras 2 intentos fallidos no se vuelve a intentar");
        assertEquals(2, all.stream().filter(e -> e.getHeader().getEventType() == NotificationEventType.NOTIFICATION_FAILED).count());
    }

    @Test
    void lasPlantillasSonDeterministasYLlevanLoNecesario() throws IOException {
        announce();
        var ann = plan().stream().filter(r -> r.template().equals("ANNOUNCED")).findFirst().get();
        var a = TemplateRenderer.render(ann.template(), ann.params());
        assertEquals(a, TemplateRenderer.render(ann.template(), ann.params()));
        assertTrue(a.title().contains(SUBJECT));
        assertTrue(a.text().contains("2026-12-15"));
        assertTrue(a.text().contains(ann.rolloutId()));
        assertTrue(a.text().contains("quitar email"), "el motivo de la petición llega al anuncio");
        var d1 = new NotificationPlanner("bss").reminders(engine.state(ann.rolloutId()), D.minusSeconds(3600 * 12)).get(0);
        assertTrue(TemplateRenderer.render("REMINDER", d1.params()).text().startsWith("Queda 1 día"));
    }

    @Test
    void losNotificationIdSonDeterministas() throws IOException {
        announce();
        assertEquals(plan().stream().map(NotificationRequest::notificationId).toList(),
                plan().stream().map(NotificationRequest::notificationId).toList());
        var ids = plan().stream().map(NotificationRequest::notificationId).toList();
        assertEquals(ids.size(), ids.stream().distinct().count());
    }

    @Test
    void unParticipanteNuevoDelLineageRecibeElAnuncioConElPlazoRestante() throws IOException {
        String id = announce();
        log.addAll(engine.observeLineage(Map.of(SUBJECT, Set.of("analytics-batch")), T0.plusSeconds(60)));
        var rs = plan();
        assertEquals(List.of("billing-app", "crm-sync", "analytics-batch"), to(rs, "ANNOUNCED"),
                "los dos del anuncio y, después, el nuevo");
        var nuevo = rs.stream().filter(r -> r.recipient().equals("analytics-batch")).findFirst().get();
        assertEquals(D.toString(), nuevo.params().get("releaseDate"));
    }

    @Test
    void losParticipantesObservadosAntesDelAnuncioNoGeneranAvisoPropio() throws IOException {
        log.addAll(engine.request(SUBJECT, D, "equipo-customers", "quitar email", List.of(), List.of("a", "b"), List.of(),
                "ana", T0));
        assertTrue(plan().isEmpty(), "todavía no hay anuncio: ANNOUNCED los cubrirá a todos");
    }

    @Test
    void laViolacionAvisaAlProductorAGobiernoYSoloALosPendientes() throws IOException {
        String id = announce();
        log.addAll(engine.submitAck(id, "billing-app", AckType.DECLARED, null, null, "bea", live(), T0));
        log.addAll(engine.observeWire((s, v) -> java.util.Optional.of(T0.plusSeconds(5)), T0.plusSeconds(10)));
        var rs = plan();
        assertEquals(List.of("equipo-customers", "platform-governance", "crm-sync"), to(rs, "VIOLATION"));
        var req = rs.stream().filter(r -> r.template().equals("VIOLATION")).findFirst().get();
        var text = TemplateRenderer.render(req.template(), req.params());
        assertTrue(text.text().contains("crm-sync") && text.title().contains("VIOLACIÓN"));
    }

    @Test
    void laAnomaliaAvisaAlProductorYAlParticipanteAfectadoYElRollbackATodos() throws IOException {
        String id = announce();
        log.addAll(engine.submitAck(id, "billing-app", AckType.DECLARED, null, null, "b", live(), T0));
        log.addAll(engine.submitAck(id, "crm-sync", AckType.DECLARED, null, null, "c", live(), T0));
        log.addAll(engine.reportReleased(id, "equipo-customers", T0.plusSeconds(1)));
        log.addAll(engine.observeMonitoring(Map.of(id, Map.of("crm-sync", new GroupHealth(5000, true))), T0.plusSeconds(60)));
        log.addAll(engine.rollback(id, "equipo-customers", "lag en crm-sync", T0.plusSeconds(120)));
        var rs = plan();
        assertEquals(List.of("equipo-customers", "crm-sync"), to(rs, "ANOMALY"));
        assertEquals(List.of("equipo-customers", "platform-governance", "billing-app", "crm-sync"), to(rs, "ROLLED_BACK"));
        var req = rs.stream().filter(r -> r.template().equals("ANOMALY")).findFirst().get();
        assertTrue(TemplateRenderer.render(req.template(), req.params()).text().contains("lag 5000"));
    }
}
