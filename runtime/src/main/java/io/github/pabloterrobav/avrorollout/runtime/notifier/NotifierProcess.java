package io.github.pabloterrobav.avrorollout.runtime.notifier;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.notify.AssessmentNotificationPlanner;
import io.github.pabloterrobav.avrorollout.notify.NotificationPlanner;
import io.github.pabloterrobav.avrorollout.notify.NotificationRequest;
import io.github.pabloterrobav.avrorollout.notify.Notifier;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.runtime.Build;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.EventPublisher;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.Settings;
import io.github.pabloterrobav.avrorollout.runtime.TopicReader;
import io.github.pabloterrobav.avrorollout.runtime.notifier.OutboxChannel;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.notifications.NotificationEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

/**
 * Modo {@code notify} (identidad {@code avro-notifier}): convierte los eventos de rollout en notificaciones.
 *
 * <p>Reproduce {@code rolloutevents}, pide al {@link NotificationPlanner} lo que hay que avisar en cada
 * evento y (con el reloj) los recordatorios, y deja que {@link Notifier} redacte, entregue y reintente lo que
 * falte. Es idempotente: lo ya entregado no se repite; lo fallido se reintenta hasta 3 veces.
 *
 * <p>Canal del laboratorio: buzón local en {@code -Dnotify.outbox=<dir>} (por defecto {@code .lab/outbox/<cluster>}).
 * {@code -Dnotify.failRecipients=a,b} simula un canal caído; {@code -Drollout.now=<ISO-8601>} simula el reloj.
 */
public final class NotifierProcess {

    private NotifierProcess() {
    }

    public static void run(ProcessConfig cfg) {
        Settings settings = cfg.settings();
        Instant now = settings.rolloutClock().instant();
        List<RolloutEvent> events = new ArrayList<>(TopicReader.values(Clients.rolloutConsumer(cfg), cfg.rolloutEventsTopic()));
        events.sort(Comparator.comparingLong(e -> e.getHeader().getObservedAt().toEpochMilli()));

        RolloutProjection rollouts = new RolloutProjection(); // al notificador le basta el estado, no el coordinador
        NotificationPlanner planner = new NotificationPlanner(cfg.cluster());
        List<NotificationRequest> wanted = new ArrayList<>();
        for (RolloutEvent e : events) {
            rollouts.apply(e);
            wanted.addAll(planner.plan(e, rollouts.find(e.getRolloutId()).orElseThrow()));
        }
        rollouts.all().forEach(s -> wanted.addAll(planner.reminders(s, now)));
        // Juicios sin rollout (D-160): a quién se avisa según severidad. -Dnotify.assessments=false lo desactiva.
        int judged = 0;
        if (settings.flag("notify.assessments", true)) {
            var ap = new AssessmentNotificationPlanner(cfg.cluster(),
                    Duration.ofHours(settings.number("notify.assessmentMaxAgeHours", 24L)),
                    Duration.ofSeconds(settings.number("notify.assessmentWindowSeconds", 900L)));
            List<SchemaAssessment> assessments = new ArrayList<>(TopicReader.values(Clients.assessmentsConsumer(cfg), cfg.assessmentsTopic()));
            assessments.sort(Comparator.comparingLong(x -> x.getHeader().getObservedAt().toEpochMilli()));
            var rs = ap.plan(assessments, now);
            wanted.addAll(rs);
            judged = rs.size();
        }

        List<NotificationEvent> published = new ArrayList<>(TopicReader.values(Clients.notificationConsumer(cfg), cfg.notificationsTopic()));
        var known = Notifier.fold(published);

        String failing = settings.string("notify.failRecipients", null);
        Set<String> fail = failing == null ? Set.of() : new HashSet<>(Arrays.asList(failing.split(",")));
        Path outbox = Path.of(settings.string("notify.outbox", ".lab/outbox/" + cfg.cluster()));
        Notifier notifier = new Notifier(cfg.cluster(), Build.VERSION, new OutboxChannel(outbox, fail), 3);
        List<NotificationEvent> out = notifier.process(wanted, known, now);

        int delivered = 0;
        int failed = 0;
        try (var producer = EventPublisher.to(Clients.notificationProducer(cfg), cfg.notificationsTopic())) {
            for (NotificationEvent e : out) {
                var md = producer.publish(e.getRolloutId(), e);
                var t = e.getHeader().getEventType();
                switch (t) {
                    case NOTIFICATION_DELIVERED -> delivered++;
                    case NOTIFICATION_FAILED -> failed++;
                    default -> { }
                }
                System.out.printf("p%d@%d | %s | %s | %s%n", md.partition(), md.offset(), t, recipient(e), template(e));
            }
        }
        System.out.printf("%d eventos de rollout, %d avisos de juicios (individuales y resúmenes); %d notificaciones pedidas; %d entregadas, %d fallidas ahora; buzón: %s%n",
                events.size(), judged, wanted.size(), delivered, failed, outbox.toAbsolutePath());
    }

    private static String recipient(NotificationEvent e) {
        return e.getNotificationRequested() != null ? e.getNotificationRequested().getRecipient() : "";
    }

    private static String template(NotificationEvent e) {
        return e.getNotificationRequested() != null ? e.getNotificationRequested().getTemplate()
                : e.getNotificationFailed() != null ? "intento " + e.getNotificationFailed().getAttempt()
                + ": " + e.getNotificationFailed().getError()
                : e.getNotificationDelivered() != null ? "intento " + e.getNotificationDelivered().getAttempt() : "";
    }
}
