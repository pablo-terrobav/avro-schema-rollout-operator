package io.github.pabloterrobav.avrorollout.operator;

import io.fabric8.kubernetes.api.model.Condition;
import io.fabric8.kubernetes.api.model.ConditionBuilder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Las condiciones de un {@code status} ({@code Ready}, {@code Accepted}…), como las usa Kubernetes. */
final class Conditions {

    private Conditions() {
    }

    /** Pone o sustituye la condición {@code type}; conserva la hora de la transición si el estado no cambia. */
    static List<Condition> set(List<Condition> current, String type, boolean ok, String reason, String message,
                               Long generation) {
        List<Condition> out = new ArrayList<>(current == null ? List.of() : current);
        String status = ok ? "True" : "False";
        String since = Instant.now().toString();
        for (Condition c : out) {
            if (c.getType().equals(type) && c.getStatus().equals(status)) {
                since = c.getLastTransitionTime();
            }
        }
        out.removeIf(c -> c.getType().equals(type));
        out.add(new ConditionBuilder().withType(type).withStatus(status).withReason(reason)
                .withMessage(message == null ? "" : message).withObservedGeneration(generation)
                .withLastTransitionTime(since).build());
        return out;
    }
}
