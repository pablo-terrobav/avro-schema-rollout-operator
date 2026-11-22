package io.github.pabloterrobav.avrorollout.notify;

import java.util.Map;
import platform.schemaecosystem.v1.notifications.RecipientKind;

/** Lo que el planificador pide notificar. {@code notificationId} es la clave de idempotencia. */
public record NotificationRequest(String notificationId, String rolloutId, String subjectName, String recipient,
                                  RecipientKind kind, String template, Map<String, String> params,
                                  String causedByEventId, long occurredAt) {
}
