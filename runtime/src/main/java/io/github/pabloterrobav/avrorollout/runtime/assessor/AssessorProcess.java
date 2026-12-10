package io.github.pabloterrobav.avrorollout.runtime.assessor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.assessor.AssessmentEngine;
import io.github.pabloterrobav.avrorollout.assessor.TopicAssessor;
import io.github.pabloterrobav.avrorollout.assessor.WireAssessor;
import io.github.pabloterrobav.avrorollout.assessor.WireTimeline;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutLedger;
import io.github.pabloterrobav.avrorollout.runtime.Build;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.EventPublisher;
import io.github.pabloterrobav.avrorollout.runtime.Readiness;
import io.github.pabloterrobav.avrorollout.runtime.Stop;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.TopicReader;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.topicfacts.TopicFact;

/**
 * Modo {@code assess}: el proceso del motor de evaluación (identidad {@code avro-assessor}, propia
 * y distinta de la del Watcher). Lee todos los hechos, los ordena, los pasa por
 * {@link AssessmentEngine} y publica en el topic de evaluaciones <b>solo</b> las que no estén ya
 * (por {@code eventId}): se puede relanzar las veces que haga falta sin duplicar (D-81).
 *
 * <p>Dos modos: {@code assess} (lote: procesa y termina) y {@code assess-live} (se pone al día y sigue).
 */
public final class AssessorProcess {

    private AssessorProcess() {
    }

    /** Lote: procesa lo que hay y termina. */
    public static void run(ProcessConfig cfg) {
        execute(cfg, null);
    }

    /** En vivo: igual que el lote al arrancar y después sigue el topic de hechos hasta Ctrl+C (D-89). */
    public static void live(ProcessConfig cfg) {
        live(cfg, Stop.onShutdown());
    }

    /** En vivo hasta que se pida {@code stop} (los tests lo paran sin apagar la JVM, fase 9). */
    public static void live(ProcessConfig cfg, Stop stop) {
        execute(cfg, stop);
    }

    /** {@code stop} nulo: lote (se pone al día y termina). */
    private static void execute(ProcessConfig cfg, Stop stop) {
        Set<String> already = publishedIds(cfg);
        RolloutLedger ledger = new RolloutLedger();
        // El suelo del wire en cada instante: la mitad de los datos de vsInUse (C-2, docs/diario/08 §8.9)
        WireTimeline timeline = new WireTimeline();
        AssessmentEngine engine = new AssessmentEngine(cfg.cluster(), Build.VERSION, ledger, timeline.floors());
        // Juicios sobre el wire (PREMATURE_SCHEMA_USE, SUBJECT_FLOOR_CHANGED): leen lineagefacts y la clasificación del motor
        WireAssessor wire = new WireAssessor(cfg.cluster(), Build.VERSION, engine::inUseClassOf, ledger);
        // Juicios sobre el ciclo de vida de los tenant topics (topicfacts) cruzado con el lineage y los rollouts
        TopicAssessor topics = new TopicAssessor(cfg.cluster(), Build.VERSION, ledger);
        // El observedAt de cada juicio es el del hecho juzgado (cuándo lo vio el watcher o el sampler), no el de esta
        // evaluación: reevaluar el historial (al subir el ruleset) no lo hace parecer reciente, y el notificador no vuelve
        // a avisar de lo antiguo (docs/diario/08 §8.15, opción b)
        int[] count = {0, 0, 0}; // hechos, publicadas, ya existían
        try (var producer = EventPublisher.to(Clients.assessmentsProducer(cfg), cfg.assessmentsTopic())
                     .skipping(already, a -> a.getHeader().getEventId());
             var consumer = Clients.factsConsumer(cfg);
             var rollouts = Clients.rolloutConsumer(cfg);
             var lineage = Clients.lineageConsumer(cfg);
             var topicFacts = Clients.topicConsumer(cfg)) {
            // Los rollouts aprobados deciden si un cambio BACKWARD está anunciado (D-117): se cargan antes de evaluar.
            TopicReader.valuesToEnd(rollouts, cfg.rolloutEventsTopic()).forEach(ledger::apply);
            // Y todo el wire, para que cada versión se clasifique con el suelo de su instante, se lea en el orden que se lea
            List<LineageFact> wireFacts = TopicReader.valuesToEnd(lineage, cfg.lineageTopic());
            wireFacts.forEach(timeline::apply);

            // Puesta al día: se leen todos los hechos existentes y se ordenan por momento (D-87).
            List<SchemaFact> backlog = TopicReader.valuesToEnd(consumer, cfg.factsTopic());
            backlog.sort(Comparator.comparingLong(f -> f.getHeader().getOccurredAt().toEpochMilli()));
            backlog.forEach(f -> {
                count[0]++;
                publish(cfg, producer, already, engine.onFact(f, f.getHeader().getObservedAt().toEpochMilli()), count);
            });
            // Después de los hechos del SR (las versiones ya están clasificadas): los hechos del wire y los de topics,
            // mezclados por momento (el borrado de un topic se juzga con los consumidores vinculados en ese instante)
            List<Item> items = new ArrayList<>();
            wireFacts.forEach(f -> items.add(new Item(f.getHeader().getOccurredAt().toEpochMilli(), f, null)));
            TopicReader.valuesToEnd(topicFacts, cfg.topicFactsTopic())
                    .forEach(f -> items.add(new Item(f.getHeader().getOccurredAt().toEpochMilli(), null, f)));
            items.sort(Comparator.comparingLong(Item::at));
            items.forEach(i -> handleLive(cfg, producer, already, wire, topics, i, count));
            System.out.printf("puesta al día: %d hechos; %d evaluaciones publicadas, %d ya existían%n",
                    count[0], count[1], count[2]);
            if (stop == null) {
                return;
            }

            stop.onStop(consumer::wakeup); // corta el poll de los hechos; si ya se pidió, el primero lanza WakeupException
            System.out.println("en vivo: siguiendo " + cfg.factsTopic());
            Readiness.live();
            try {
                while (!stop.requested()) {
                    for (ConsumerRecord<String, SchemaFact> r : consumer.poll(Duration.ofSeconds(1))) {
                        // un rollout pudo declararse hace un instante: se actualiza el libro antes de evaluar
                        refreshLedger(rollouts, ledger);
                        if (r.value() != null) {
                            count[0]++;
                            publish(cfg, producer, already, engine.onFact(r.value(),
                                    r.value().getHeader().getObservedAt().toEpochMilli()), count);
                        }
                    }
                    // hechos nuevos del wire: el libro al día (READY/rollback) antes de juzgar
                    var newWire = lineage.poll(Duration.ofMillis(100));
                    if (!newWire.isEmpty()) {
                        refreshLedger(rollouts, ledger);
                    }
                    for (ConsumerRecord<String, LineageFact> r : newWire) {
                        if (r.value() != null) {
                            timeline.apply(r.value());
                            handleLive(cfg, producer, already, wire, topics, new Item(0, r.value(), null), count);
                        }
                    }
                    var newTopics = topicFacts.poll(Duration.ofMillis(100));
                    if (!newTopics.isEmpty()) {
                        refreshLedger(rollouts, ledger);
                    }
                    for (ConsumerRecord<String, TopicFact> r : newTopics) {
                        if (r.value() != null) {
                            handleLive(cfg, producer, already, wire, topics, new Item(0, null, r.value()), count);
                        }
                    }
                }
            } catch (org.apache.kafka.common.errors.WakeupException e) {
                // la parada llegó durante un poll
            }
            System.out.printf("parada solicitada; total %d publicadas%n", count[1]);
        }
    }

    /** Un hecho del wire/lineage o de topics, con su momento para ordenar el histórico. */
    private record Item(long at, LineageFact lineage, TopicFact topic) {
    }

    private static void handleLive(ProcessConfig cfg, EventPublisher<SchemaAssessment> producer,
                                   Set<String> already, WireAssessor wire, TopicAssessor topics, Item i, int[] count) {
        if (i.lineage() != null) {
            topics.onLineageFact(i.lineage());
            publish(cfg, producer, already, wire.onLineageFact(i.lineage(),
                    i.lineage().getHeader().getObservedAt().toEpochMilli()), count);
        } else {
            publish(cfg, producer, already, topics.onTopicFact(i.topic(),
                    i.topic().getHeader().getObservedAt().toEpochMilli()), count);
        }
    }

    /**
     * El libro de rollouts al día antes de juzgar: todo lo publicado hasta ahora, no lo que traiga un {@code poll} corto
     * (antes, uno de 100 ms: podía dejar fuera un rollout recién completado, docs/diario/08 §9.14).
     */
    private static void refreshLedger(org.apache.kafka.clients.consumer.Consumer<String,
            platform.schemaecosystem.v1.rolloutevents.RolloutEvent> rollouts, RolloutLedger ledger) {
        TopicReader.catchUp(rollouts, x -> {
            if (x.value() != null) {
                ledger.apply(x.value());
            }
        });
    }

    private static void publish(ProcessConfig cfg, EventPublisher<SchemaAssessment> producer,
                                Set<String> already, List<SchemaAssessment> assessments, int[] count) {
        for (SchemaAssessment a : assessments) {
            String key = SubjectRefs.key(SubjectRefs.of(cfg.cluster(), a.getSubjectName()), a.getSubjectName());
            var md = producer.publish(key, a);
            if (md == null) {
                count[2]++; // ya estaba publicada
                continue;
            }
            count[1]++;
            print(a, md.partition(), md.offset());
        }
    }

    private static void print(SchemaAssessment a, int partition, long offset) {
        String what = a.getSchemaChangeClassified() != null
                ? "v%d vsPrevious=%s vsLive=%s vsAll=%s".formatted(a.getSchemaChangeClassified().getVersion(),
                        a.getSchemaChangeClassified().getVsPrevious().getChangeClass(),
                        a.getSchemaChangeClassified().getVsLive().getChangeClass(),
                        a.getSchemaChangeClassified().getVsAll().getChangeClass())
                : a.getCompatWindowClosed() != null
                ? "ventana %s cerrada tras %d ms, versiones %s".formatted(a.getCompatWindowClosed().getCompatibility(),
                        a.getCompatWindowClosed().getDurationMs(), a.getCompatWindowClosed().getVersionsRegistered())
                : a.getSubjectFloorChanged() != null
                ? "suelo %s -> %s (%s) vivas %s".formatted(a.getSubjectFloorChanged().getPreviousFloor(),
                        a.getSubjectFloorChanged().getNewFloor(), a.getSubjectFloorChanged().getReason(),
                        a.getSubjectFloorChanged().getLiveVersions())
                : "%s %s".formatted(a.getPolicyViolation().getRuleId(), a.getPolicyViolation().getSeverity());
        System.out.printf("p%d@%d | %s | %s | %s%n", partition, offset, a.getHeader().getEventType(),
                a.getSubjectName(), what);
    }

    private static Set<String> publishedIds(ProcessConfig cfg) {
        Set<String> ids = new HashSet<>();
        TopicReader.values(Clients.assessmentsConsumer(cfg), cfg.assessmentsTopic())
                .forEach(a -> ids.add(a.getHeader().getEventId()));
        return ids;
    }
}
