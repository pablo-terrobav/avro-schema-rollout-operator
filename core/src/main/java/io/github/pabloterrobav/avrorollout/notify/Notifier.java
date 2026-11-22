package io.github.pabloterrobav.avrorollout.notify;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import platform.schemaecosystem.v1.notifications.EventHeader;
import platform.schemaecosystem.v1.notifications.EventSource;
import platform.schemaecosystem.v1.notifications.NotificationDelivered;
import platform.schemaecosystem.v1.notifications.NotificationEvent;
import platform.schemaecosystem.v1.notifications.NotificationEventType;
import platform.schemaecosystem.v1.notifications.NotificationFailed;
import platform.schemaecosystem.v1.notifications.NotificationRendered;
import platform.schemaecosystem.v1.notifications.NotificationRequested;
import platform.schemaecosystem.v1.notifications.RenderedBy;
import platform.schemaecosystem.v1.notifications.SubjectRef;

/**
 * Ciclo de vida de una notificación: {@code REQUESTED → RENDERED → DELIVERED | FAILED}, con reintentos.
 * Recibe lo pedido y lo ya publicado (fold del topic) y devuelve solo los eventos que faltan, así que es
 * idempotente: ejecutarlo dos veces no duplica ni reentrega.
 */
public final class Notifier {

    /** Lo que ya consta de una notificación en el topic. */
    public static final class Known {
        public boolean requested;
        public NotificationRendered rendered;
        public boolean delivered;
        public int failedAttempts;
    }

    private final String cluster;
    private final String version;
    private final Channel channel;
    private final int maxAttempts;

    public Notifier(String cluster, String componentVersion, Channel channel, int maxAttempts) {
        this.cluster = cluster;
        this.version = componentVersion;
        this.channel = channel;
        this.maxAttempts = maxAttempts;
    }

    /** Fold de los eventos ya publicados, por {@code notificationId}. */
    public static Map<String, Known> fold(List<NotificationEvent> published) {
        Map<String, Known> m = new java.util.HashMap<>();
        for (NotificationEvent e : published) {
            Known k = m.computeIfAbsent(e.getNotificationId(), x -> new Known());
            switch (e.getHeader().getEventType()) {
                case NOTIFICATION_REQUESTED -> k.requested = true;
                case NOTIFICATION_RENDERED -> k.rendered = e.getNotificationRendered();
                case NOTIFICATION_DELIVERED -> k.delivered = true;
                case NOTIFICATION_FAILED -> k.failedAttempts++;
                default -> { }
            }
        }
        return m;
    }

    /**
     * @param wanted lo que hay que notificar (lo que sale del planificador)
     * @param known  lo ya publicado; se actualiza con lo que se produce
     */
    public List<NotificationEvent> process(List<NotificationRequest> wanted, Map<String, Known> known, Instant now) {
        List<NotificationEvent> out = new ArrayList<>();
        for (NotificationRequest r : wanted) {
            Known k = known.computeIfAbsent(r.notificationId(), x -> new Known());
            if (k.delivered) {
                continue;
            }
            if (!k.requested) {
                out.add(event(r, NotificationEventType.NOTIFICATION_REQUESTED, "", now, b ->
                        b.setNotificationRequested(NotificationRequested.newBuilder().setRecipient(r.recipient())
                                .setRecipientKind(r.kind()).setTemplate(r.template()).setChannel(channel.name())
                                .setParams(r.params()).setCausedByEventId(r.causedByEventId()).build())));
                k.requested = true;
            }
            if (k.failedAttempts >= maxAttempts) {
                continue; // agotados los reintentos: queda FAILED a la vista del operador
            }
            if (k.rendered == null) {
                var text = TemplateRenderer.render(r.template(), r.params());
                k.rendered = NotificationRendered.newBuilder().setRenderedBy(RenderedBy.TEMPLATE)
                        .setTemplateVersion(TemplateRenderer.VERSION).setTitle(text.title()).setText(text.text()).build();
                NotificationRendered rendered = k.rendered;
                out.add(event(r, NotificationEventType.NOTIFICATION_RENDERED, "", now,
                        b -> b.setNotificationRendered(rendered)));
            }
            int attempt = k.failedAttempts + 1;
            try {
                String where = channel.deliver(r.recipient(), k.rendered.getTitle(), k.rendered.getText());
                out.add(event(r, NotificationEventType.NOTIFICATION_DELIVERED, "/" + attempt, now, b ->
                        b.setNotificationDelivered(NotificationDelivered.newBuilder().setChannel(channel.name())
                                .setAttempt(attempt).setDestination(where).build())));
                k.delivered = true;
            } catch (Exception ex) {
                out.add(event(r, NotificationEventType.NOTIFICATION_FAILED, "/" + attempt, now, b ->
                        b.setNotificationFailed(NotificationFailed.newBuilder().setChannel(channel.name())
                                .setAttempt(attempt).setError(String.valueOf(ex.getMessage())).build())));
                k.failedAttempts++;
            }
        }
        return out;
    }

    private NotificationEvent event(NotificationRequest r, NotificationEventType type, String disc, Instant now,
                                    java.util.function.Consumer<NotificationEvent.Builder> slot) {
        String id = EventIds.v5(r.notificationId() + "/" + type + disc);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(type)
                .setOccurredAt(Instant.ofEpochMilli(r.occurredAt())).setObservedAt(now)
                .setSource(EventSource.newBuilder().setComponent("avro-notifier").setInstance(cluster)
                        .setVersion(version).build())
                .setSourcePosition(null).setCorrelationId(r.rolloutId()).setCausationId(r.causedByEventId()).build();
        var ref = io.github.pabloterrobav.avrorollout.common.SubjectRefs.of(cluster, r.subjectName());
        var b = NotificationEvent.newBuilder().setHeader(header).setNotificationId(r.notificationId())
                .setRolloutId(r.rolloutId()).setSubjectName(r.subjectName())
                .setSubjectRef(SubjectRef.newBuilder().setCluster(ref.getCluster()).setDomain(ref.getDomain())
                        .setSubject(ref.getSubject()).setMajorVersion(ref.getMajorVersion()).build());
        slot.accept(b);
        return b.build();
    }
}
