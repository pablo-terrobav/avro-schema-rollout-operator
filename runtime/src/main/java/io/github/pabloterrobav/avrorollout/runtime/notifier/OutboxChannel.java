package io.github.pabloterrobav.avrorollout.runtime.notifier;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.notify.Channel;

/**
 * Buzón local: añade cada notificación a {@code <dir>/<destinatario>.log}. Sirve para ver en el laboratorio
 * qué recibiría cada equipo sin depender de ningún servicio externo. {@code failRecipients} simula un canal
 * caído para esos destinatarios (para probar reintentos).
 */
public final class OutboxChannel implements Channel {
    private final Path dir;
    private final Set<String> failRecipients;

    public OutboxChannel(Path dir, Set<String> failRecipients) {
        this.dir = dir;
        this.failRecipients = failRecipients;
    }

    @Override
    public String name() {
        return "outbox";
    }

    @Override
    public String deliver(String recipient, String title, String text) throws IOException {
        if (failRecipients.contains(recipient)) {
            throw new IOException("canal no disponible para " + recipient + " (simulado)");
        }
        Files.createDirectories(dir);
        Path file = dir.resolve(recipient.replaceAll("[^A-Za-z0-9._-]", "_") + ".log");
        Files.writeString(file, "=== " + title + " ===\n" + text + "\n\n", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        return file.toString();
    }
}
