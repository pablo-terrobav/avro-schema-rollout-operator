package io.github.pabloterrobav.avrorollout.runtime.check;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import io.github.pabloterrobav.avrorollout.check.EventMatcher;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.TopicReader;
import io.github.pabloterrobav.avrorollout.runtime.setup.SetupProcess;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;

/**
 * Espera a que lo publicado cumpla una condición, con un tiempo límite, e imprime ✅ o ❌. Es como se comprueban solas
 * las demostraciones: los procesos son asíncronos, así que la condición se cumple "en unos segundos", no "ahora".
 *
 * <pre>
 * await rollout       subject=S status=COMPLETED            # estado del último rollout del subject (o id=…)
 * await rolloutevents subject=S type=CONSUMER_ACK_EVALUATED result=REJECTED participant=billing-app
 * await assessments   subject=S type=POLICY_VIOLATION rule=UNANNOUNCED_BACKWARD_CHANGE
 * await notifications subject=S template=VIOLATION count=1
 * </pre>
 * Comunes: {@code timeout=} (segundos, 60 por defecto) y {@code count=} (cuántos eventos deben cumplirla, 1). Las demás
 * claves son las de {@link EventMatcher}. No escribe nada.
 */
public final class AwaitProcess {

    private AwaitProcess() {
    }

    /** @return si se cumplió antes del tiempo límite */
    public static boolean run(ProcessConfig cfg, String what, Map<String, String> args) {
        Map<String, String> conditions = new LinkedHashMap<>(args);
        int timeout = Integer.parseInt(conditions.getOrDefault("timeout", "60"));
        int count = Integer.parseInt(conditions.getOrDefault("count", "1"));
        conditions.remove("timeout");
        conditions.remove("count");
        String label = what + " " + String.join(" ", conditions.entrySet().stream()
                .map(e -> e.getKey() + "=" + e.getValue()).toList());
        String family = what.equals("rollout") ? "rolloutevents" : what;
        if (!SetupProcess.FAMILIES.contains(family)) {
            throw new IllegalArgumentException("se espera rollout o una familia: " + SetupProcess.FAMILIES);
        }
        Instant deadline = Instant.now().plusSeconds(timeout);
        String seen = "";
        try (KafkaConsumer<String, GenericRecord> consumer = Clients.avroConsumer(cfg, "avro-await-" + cfg.cluster())) {
            while (true) {
                List<GenericRecord> events = TopicReader.valuesToEnd(consumer, SetupProcess.topic(cfg, family));
                Result r = what.equals("rollout") ? rollout(events, conditions) : events(events, conditions, count);
                if (r.ok()) {
                    System.out.println("✅ " + label + "  →  " + r.detail());
                    return true;
                }
                seen = r.detail();
                if (Instant.now().isAfter(deadline)) {
                    System.out.println("❌ " + label + "  (no se cumplió en " + timeout + " s)\n   visto: " + seen);
                    return false;
                }
                sleep(Duration.ofSeconds(1));
            }
        }
    }

    private record Result(boolean ok, String detail) {
    }

    private static Result events(List<GenericRecord> events, Map<String, String> conditions, int count) {
        List<GenericRecord> hits = events.stream().filter(e -> EventMatcher.matches(e, conditions)).toList();
        if (hits.size() >= count) {
            return new Result(true, (count > 1 ? hits.size() + " eventos; el primero: " : "")
                    + EventMatcher.describe(hits.get(0)));
        }
        // Para explicar el ❌: lo último que hay del mismo subject (o del topic, si no se filtra por subject)
        String subject = conditions.get("subject");
        List<GenericRecord> same = events.stream()
                .filter(e -> subject == null || EventMatcher.matches(e, Map.of("subject", subject))).toList();
        List<String> last = same.subList(Math.max(0, same.size() - 6), same.size()).stream()
                .map(EventMatcher::describe).toList();
        return new Result(false, hits.size() + "/" + count + " eventos que la cumplen; últimos del subject: " + last);
    }

    private static Result rollout(List<GenericRecord> events, Map<String, String> conditions) {
        String want = conditions.get("status");
        if (want == null || (!conditions.containsKey("subject") && !conditions.containsKey("id"))) {
            throw new IllegalArgumentException("await rollout necesita status= y subject= o id=");
        }
        RolloutProjection p = new RolloutProjection();
        events.forEach(e -> p.apply((RolloutEvent) e));
        var latest = p.all().stream()
                .filter(s -> !conditions.containsKey("subject") || s.subjectName().equals(conditions.get("subject")))
                .filter(s -> !conditions.containsKey("id") || s.rolloutId().equals(conditions.get("id")))
                .max(Comparator.comparing(RolloutState::requestedAt));
        if (latest.isEmpty()) {
            return new Result(false, "ningún rollout");
        }
        RolloutState s = latest.get();
        String detail = "%s %s participantes=%s".formatted(s.rolloutId(), s.status(), s.participants());
        return new Result(s.status().name().equals(want), detail);
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
