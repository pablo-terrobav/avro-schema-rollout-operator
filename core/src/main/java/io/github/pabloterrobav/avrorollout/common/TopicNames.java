package io.github.pabloterrobav.avrorollout.common;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Nomenclatura del caso de partida: topic {@code <cluster>.<dominio>.<subject>.<versión>.<tenant>} ↔ subject
 * {@code <cluster>.<dominio>.<subject>.<versión>-value} (TopicNameStrategy). N topics de tenant por subject.
 * El dominio {@code platform} es infraestructura propia (hechos, evaluaciones...), no contratos de negocio.
 */
public final class TopicNames {

    public record Parsed(String subjectName, String tenant) {
    }

    private TopicNames() {
    }

    public static Optional<Parsed> parse(String cluster, String topic) {
        Matcher m = Pattern.compile("^" + Pattern.quote(cluster)
                + "\\.([a-z0-9][a-z0-9-]*)\\.([a-z0-9][a-z0-9-]*)\\.(v[0-9]+)\\.(.+)$").matcher(topic);
        if (!m.matches() || m.group(1).equals("platform")) {
            return Optional.empty();
        }
        return Optional.of(new Parsed(cluster + "." + m.group(1) + "." + m.group(2) + "." + m.group(3) + "-value",
                m.group(4)));
    }
}
