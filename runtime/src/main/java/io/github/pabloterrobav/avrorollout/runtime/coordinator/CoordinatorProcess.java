package io.github.pabloterrobav.avrorollout.runtime.coordinator;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.rollout.AckVerifier;
import io.github.pabloterrobav.avrorollout.rollout.RolloutEngine;
import io.github.pabloterrobav.avrorollout.rollout.RolloutOrder;
import io.github.pabloterrobav.avrorollout.rollout.RolloutPolicy;
import io.github.pabloterrobav.avrorollout.rollout.RolloutRejectedException;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.runtime.Build;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.EventPublisher;
import io.github.pabloterrobav.avrorollout.runtime.FactsReader;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.Settings;
import io.github.pabloterrobav.avrorollout.runtime.TopicReader;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.rolloutevents.AckType;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/**
 * Proceso del coordinador de rollouts (identidad {@code avro-coordinator}).
 *
 * <ul>
 *   <li>{@code rollout <config> <orden> clave=valor...}: una orden de una persona. El coordinador la valida con
 *       {@link RolloutEngine} y publica los eventos aceptados; si la rechaza no publica nada (docs/diario/04: Kafka
 *       transporta eventos aceptados, nunca órdenes).</li>
 *   <li>{@code coordinate <config>}: observación y reloj. Lee las evaluaciones, anuncia los rollouts cuyo cambio
 *       ya se registró y marca los vencidos. Idempotente: relanzarlo no duplica.</li>
 * </ul>
 * La política se fija con {@code -Drollout.minNoticeBusinessDays=N} y {@code -Drollout.requiresApproval=true}.
 * {@code at=<ISO-8601>} en cualquier orden (y {@code -Drollout.now=} en {@code coordinate}) sustituye al reloj: sirve para simular el
 * paso del tiempo en el laboratorio.
 */
public final class CoordinatorProcess {

    private CoordinatorProcess() {
    }

    // ---- órdenes ------------------------------------------------------------------------------

    public static void rollout(ProcessConfig cfg, String command, String[] rawArgs) {
        try {
            order(cfg, command, rawArgs);
        } catch (RolloutRejectedException | IllegalArgumentException e) {
            System.err.println("RECHAZADO: " + e.getMessage());
            System.exit(1);
        }
    }

    /**
     * Una orden de una persona, sin salir del proceso: valida, publica los eventos aceptados y los devuelve. Si la
     * rechaza lanza {@link RolloutRejectedException} (o {@link IllegalArgumentException} si faltan argumentos) y no
     * publica nada. {@link #rollout} es la misma orden para la línea de comandos; esta es la de los tests.
     */
    public static List<RolloutEvent> order(ProcessConfig cfg, String command, String[] rawArgs) {
        Map<String, String> a = args(rawArgs);
        if (command.equals("status")) {
            RolloutEngine engine = newEngine(cfg);
            replay(cfg, engine);
            printStatus(engine);
            return List.of();
        }
        // Las órdenes usan su propio at=; -Drollout.now solo mueve el reloj del ciclo de coordinación (como siempre)
        Instant now = a.containsKey("at") ? Instant.parse(a.get("at")) : Instant.now();
        return order(cfg, parse(cfg, command, a), now);
    }

    /**
     * Una orden tipada: reproduce el estado, la valida con {@link RolloutEngine}, publica los eventos aceptados y los
     * devuelve. Es la entrada que usará el operador (el {@code spec} de un recurso se traduce a un {@link RolloutOrder}).
     */
    public static List<RolloutEvent> order(ProcessConfig cfg, RolloutOrder order, Instant now) {
        return order(cfg, order, now, null);
    }

    /**
     * Con clave de idempotencia (el operador, docs/diario/08 §4.6): la misma orden con la misma clave da los mismos
     * {@code eventId}, y los que ya están publicados no se repiten.
     */
    public static List<RolloutEvent> order(ProcessConfig cfg, RolloutOrder order, Instant now, String key) {
        RolloutEngine engine = newEngine(cfg);
        Set<String> published = replay(cfg, engine);
        List<RolloutEvent> events = engine.handle(order, s -> writers(cfg, s), now, key);
        publish(cfg, events, published);
        events.stream().findFirst().ifPresent(e -> System.out.println("rolloutId: " + e.getRolloutId()));
        printStatus(engine);
        return events;
    }

    /** De {@code clave=valor} (línea de comandos) a una orden tipada. */
    static RolloutOrder parse(ProcessConfig cfg, String command, Map<String, String> a) {
        return switch (command) {
            case "request" -> {
                // auto=true: los participantes salen del lineage (consumer groups enlazados al subject)
                String subject = need(a, "subject");
                List<String> observed = "true".equals(a.get("auto"))
                        ? List.copyOf(LineageProcess.groupsBySubject(cfg).getOrDefault(subject, Set.of())) : List.of();
                yield new RolloutOrder.Request(subject, Instant.parse(need(a, "release")), need(a, "owner"),
                        need(a, "reason"), a.containsKey("participants") ? list(a.get("participants")) : List.of(),
                        observed, a.containsKey("contacts") ? list(a.get("contacts")) : List.of(), need(a, "by"));
            }
            case "approve" -> new RolloutOrder.Approve(need(a, "id"), need(a, "by"));
            case "ack" -> new RolloutOrder.Ack(need(a, "id"), need(a, "participant"),
                    AckType.valueOf(need(a, "type").toUpperCase()),
                    a.containsKey("reader") ? readFile(a.get("reader")) : null, a.get("justification"), need(a, "by"));
            case "waive" -> new RolloutOrder.Waive(need(a, "id"), need(a, "participant"), a.get("justification"),
                    need(a, "by"));
            case "extend" -> new RolloutOrder.Extend(need(a, "id"), Instant.parse(need(a, "release")), need(a, "reason"),
                    need(a, "by"));
            case "released" -> new RolloutOrder.Released(need(a, "id"), need(a, "by"));
            case "rollback" -> new RolloutOrder.Rollback(need(a, "id"), need(a, "reason"), need(a, "by"));
            case "complete" -> new RolloutOrder.Complete(need(a, "id"), need(a, "by"));
            case "cancel" -> new RolloutOrder.Cancel(need(a, "id"), need(a, "reason"), need(a, "by"));
            default -> throw new RolloutRejectedException("orden desconocida: " + command
                    + " (request|approve|ack|waive|extend|released|rollback|complete|cancel|status)");
        };
    }

    // ---- observación y reloj ------------------------------------------------------------------

    public static void coordinate(ProcessConfig cfg) {
        // -Drollout.now=<ISO-8601> sustituye al reloj (simular el paso del tiempo en el laboratorio)
        Instant now = cfg.settings().rolloutClock().instant();
        RolloutEngine engine = newEngine(cfg);
        Set<String> published = replay(cfg, engine);
        List<SchemaAssessment> assessments = readAssessments(cfg);
        List<RolloutEvent> events = new ArrayList<>();
        for (SchemaAssessment as : assessments) {
            events.addAll(engine.onAssessment(as, now));
        }
        try {
            events.addAll(engine.observeLineage(LineageProcess.groupsBySubject(cfg), now));
        } catch (RuntimeException e) {
            System.err.println("lineage no disponible (se ignora en este ciclo): " + e.getMessage());
        }
        try {
            events.addAll(engine.observeWire(LineageProcess.wireEvidence(cfg), now));
        } catch (RuntimeException e) {
            System.err.println("wire no disponible (se ignora en este ciclo): " + e.getMessage());
        }
        try {
            events.addAll(engine.observeMonitoring(MonitoringProbe.measure(cfg, engine), now));
        } catch (RuntimeException e) {
            System.err.println("monitorización no disponible (se ignora en este ciclo): " + e.getMessage());
        }
        events.addAll(engine.tick(now));
        int n = publish(cfg, events, published);
        System.out.printf("%d evaluaciones leídas; %d eventos de rollout publicados%n", assessments.size(), n);
        printStatus(engine);
    }

    /** El estado de todos los rollouts del cluster, recién reconstruido desde Kafka (lo lee el operador). */
    public static RolloutProjection snapshot(ProcessConfig cfg) {
        RolloutEngine engine = newEngine(cfg);
        replay(cfg, engine);
        return engine.projection();
    }

    // ---- estado y E/S ---------------------------------------------------------------------------

    private static RolloutEngine newEngine(ProcessConfig cfg) {
        Settings s = cfg.settings();
        var policy = new RolloutPolicy(s.integer("rollout.minNoticeBusinessDays", 10),
                s.flag("rollout.requiresApproval", false),
                java.time.Duration.ofSeconds(s.number("rollout.monitoringSeconds", 24 * 3600L)),
                s.number("rollout.lagThreshold", 1000L));
        return new RolloutEngine(cfg.cluster(), Build.VERSION, policy);
    }

    /** Reproduce los eventos ya publicados (el estado es su fold) y devuelve sus eventId. */
    private static Set<String> replay(ProcessConfig cfg, RolloutEngine engine) {
        Set<String> ids = new HashSet<>();
        List<RolloutEvent> events = new ArrayList<>(TopicReader.values(Clients.rolloutConsumer(cfg), cfg.rolloutEventsTopic()));
        // El orden entre particiones no está definido; dentro de un rollout (misma clave, misma partición) sí.
        events.sort(Comparator.comparingLong(e -> e.getHeader().getObservedAt().toEpochMilli()));
        for (RolloutEvent e : events) {
            engine.apply(e);
            ids.add(e.getHeader().getEventId());
        }
        return ids;
    }

    private static int publish(ProcessConfig cfg, List<RolloutEvent> events, Set<String> published) {
        int n = 0;
        try (var producer = EventPublisher.to(Clients.rolloutProducer(cfg), cfg.rolloutEventsTopic())
                .skipping(published, e -> e.getHeader().getEventId())) {
            for (RolloutEvent e : events) {
                var md = producer.publish(e.getRolloutId(), e);
                if (md != null) {
                    n++;
                    System.out.printf("p%d@%d | %s | %s%n", md.partition(), md.offset(), e.getHeader().getEventType(),
                            e.getSubjectName());
                }
            }
        }
        return n;
    }

    private static List<SchemaAssessment> readAssessments(ProcessConfig cfg) {
        List<SchemaAssessment> out = new ArrayList<>(TopicReader.values(Clients.assessmentsConsumer(cfg), cfg.assessmentsTopic()));
        // por momento del hecho; estable, conserva el orden dentro de cada partición
        out.sort(Comparator.comparingLong(x -> x.getHeader().getOccurredAt().toEpochMilli()));
        return out;
    }

    /**
     * Las versiones conocidas de un subject, reconstruidas solo con los hechos (D-75). Incluye las soft-deleted, que
     * pueden seguir en los topics; las borradas del todo (hard delete) no, porque ya no hay esquema con el que leerlas.
     */
    private static List<Existing> knownSchemas(ProcessConfig cfg, String subject) {
        Map<Integer, Schema> schemas = new TreeMap<>();
        List<SchemaFact> facts = new ArrayList<>();
        FactsReader.readAll(cfg, r -> {
            if (r.value() != null && subject.equals(r.value().getSubjectName())) {
                facts.add(r.value());
            }
        });
        facts.sort(Comparator.comparingLong(f -> f.getHeader().getOccurredAt().toEpochMilli()));
        for (SchemaFact f : facts) {
            switch (f.getHeader().getEventType()) {
                case VERSION_REGISTERED -> schemas.put(f.getVersionRegistered().getVersion(),
                        parse(f.getVersionRegistered().getSchemaText()));
                case VERSION_HARD_DELETED -> schemas.remove(f.getVersionHardDeleted().getVersion());
                case STATE_OBSERVED -> {
                    schemas.clear();
                    for (var o : f.getStateObserved().getVersions()) {
                        schemas.put(o.getVersion(), parse(o.getSchemaText()));
                    }
                }
                default -> { }
            }
        }
        List<Existing> known = new ArrayList<>();
        schemas.forEach((v, schema) -> {
            if (schema != null) {
                known.add(new Existing(v, schema));
            }
        });
        return known;
    }

    /** C-1: las versiones contra las que se comprueba un ack VERIFIED de este rollout. */
    private static List<Existing> writers(ProcessConfig cfg, RolloutState s) {
        if (s.announcedVersion() == null) {
            return List.of(); // sin anunciar no se aceptan acks: lo rechaza el motor
        }
        var w = AckVerifier.writersFor(knownSchemas(cfg, s.subjectName()), s.announcedVersion(),
                LineageProcess.wireFloor(cfg, s.subjectName()));
        System.out.println("ack VERIFIED: se comprueba contra " + w.versions().stream().map(e -> "v" + e.version()).toList()
                + " (" + w.basis() + ")");
        return w.versions();
    }

    private static void printStatus(RolloutEngine engine) {
        if (engine.all().isEmpty()) {
            System.out.println("(sin rollouts)");
        }
        for (var s : engine.all()) {
            System.out.printf("%s  %-38s %-20s D=%s  v%s  %s%s%n", s.rolloutId(), s.subjectName(), s.status(), s.releaseDate(),
                    s.announcedVersion() == null ? "?" : s.announcedVersion().toString(), s.participants(),
                    (s.violationAt() == null ? "" : "  ⚠ VIOLACIÓN (wire " + s.violationAt() + ")")
                            + (s.anomalies().isEmpty() ? "" : "  ⚠ ANOMALÍAS " + s.anomalies()));
        }
    }

    // ---- argumentos -------------------------------------------------------------------------------

    private static Map<String, String> args(String[] raw) {
        Map<String, String> m = new HashMap<>();
        for (String s : raw) {
            int i = s.indexOf('=');
            if (i <= 0) {
                throw new IllegalArgumentException("argumento no válido (se espera clave=valor): " + s);
            }
            m.put(s.substring(0, i), s.substring(i + 1));
        }
        return m;
    }

    private static String need(Map<String, String> a, String key) {
        String v = a.get(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("falta " + key + "=...");
        }
        return v;
    }

    private static List<String> list(String csv) {
        return Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
    }

    private static String readFile(String path) {
        try {
            return java.nio.file.Files.readString(java.nio.file.Path.of(path));
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("no se puede leer " + path + ": " + e.getMessage());
        }
    }

    private static Schema parse(String text) {
        try {
            return text == null ? null : new Schema.Parser().parse(text);
        } catch (SchemaParseException e) {
            return null;
        }
    }
}
