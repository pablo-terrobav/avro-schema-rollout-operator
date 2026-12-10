package io.github.pabloterrobav.avrorollout.runtime.watcher;

import java.time.Duration;
import java.util.List;
import io.github.pabloterrobav.avrorollout.runtime.Build;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.EventPublisher;
import io.github.pabloterrobav.avrorollout.runtime.Readiness;
import io.github.pabloterrobav.avrorollout.runtime.Stop;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.watcher.Checkpoint;
import io.github.pabloterrobav.avrorollout.watcher.Pipeline;
import io.github.pabloterrobav.avrorollout.watcher.SchemasProjection;
import io.github.pabloterrobav.avrorollout.watcher.SchemasRecordParser;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** El proceso del Watcher (identidad {@code avro-watcher}): {@code _schemas} → {@code schemafacts}. La lógica está en {@link Pipeline}. */
public final class WatcherProcess {

    private static final Logger LOG = LoggerFactory.getLogger(WatcherProcess.class);

    private WatcherProcess() {
    }

    /** En producción: hasta que se apague la JVM; un error fatal termina el proceso con código 1. */
    public static void run(ProcessConfig cfg) {
        try {
            run(cfg, Stop.onShutdown());
        } catch (Fatal e) {
            System.exit(1);
        }
    }

    /** Un error fatal del Watcher en vivo (ya registrado): se detiene sin avanzar y se reanudará desde el checkpoint. */
    public static final class Fatal extends RuntimeException {
        Fatal(Exception cause) {
            super("Watcher detenido: " + cause.getMessage(), cause);
        }
    }

    /**
     * En vivo hasta que se pida {@code stop} (los tests lo paran sin apagar la JVM, fase 9). Un error fatal se registra
     * y se lanza como {@link Fatal}: el Watcher se detiene sin avanzar.
     */
    public static void run(ProcessConfig cfg, Stop stop) {
        Checkpoint checkpoint = CheckpointReader.read(cfg);
        LOG.info("[{}] checkpoint: {}", cfg.cluster(), checkpoint.cold()
                ? "ninguno (arranque en frío: se emitirá una foto del estado)"
                : "offset " + checkpoint.offset() + (checkpoint.snapshot()
                        ? " (foto con " + checkpoint.snapshotIds().size() + " hechos: se completará si quedó a medias)" : ""));
        try (var producer = EventPublisher.to(Clients.factsProducer(cfg), cfg.factsTopic())) {
            loop(cfg, checkpoint, stop, kf -> {
                // Envío síncrono (D-43): mantiene válido el checkpoint por máximo.
                var md = producer.publish(kf.key(), kf.fact());
                LOG.info("[{}] {} -> {} {} ({}-{}@{})", cfg.cluster(), kf.fact().getHeader().getSourcePosition(),
                        kf.fact().getHeader().getEventType(), kf.key(), md.topic(), md.partition(), md.offset());
            });
        } catch (WakeupException e) {
            LOG.info("[{}] parada solicitada", cfg.cluster());
        } catch (Exception e) {
            LOG.error("[{}] error fatal: el Watcher se detiene sin avanzar (se reanudará desde el checkpoint)",
                    cfg.cluster(), e);
            throw new Fatal(e);
        }
    }

    /**
     * Una pasada acotada del Watcher: lee {@code _schemas} desde el checkpoint hasta el final que había al empezar,
     * publica los hechos (igual que {@code run}) y termina. Devuelve cuántos ha publicado. Es el punto de entrada de
     * los tests de integración: {@code run} es la misma lógica, pero en vivo y sin terminar.
     */
    public static int publishOnce(ProcessConfig cfg) {
        Checkpoint checkpoint = CheckpointReader.read(cfg);
        int[] n = {0};
        try (var producer = EventPublisher.to(Clients.factsProducer(cfg), cfg.factsTopic())) {
            loop(cfg, checkpoint, true, kf -> {
                producer.publish(kf.key(), kf.fact());
                n[0]++;
            });
        }
        return n[0];
    }

    /** Bucle de lectura de {@code _schemas}; la lógica está en {@link Pipeline}. */
    public static void loop(ProcessConfig cfg, Checkpoint checkpoint, boolean stopAtEnd,
                             java.util.function.Consumer<SchemasProjection.KeyedFact> sink) {
        loop(cfg, checkpoint, stopAtEnd ? null : Stop.onShutdown(), sink);
    }

    /** {@code stop} nulo: lee hasta el final que había al empezar y termina; si no, sigue hasta que se pida parar. */
    private static void loop(ProcessConfig cfg, Checkpoint checkpoint, Stop stop,
                             java.util.function.Consumer<SchemasProjection.KeyedFact> sink) {
        boolean stopAtEnd = stop == null;
        TopicPartition tp = new TopicPartition(cfg.schemasTopic(), 0); // _schemas tiene siempre 1 partición
        try (KafkaConsumer<String, String> consumer = Clients.schemasConsumer(cfg)) {
            if (!stopAtEnd) {
                stop.onStop(consumer::wakeup); // corta el poll; run lo recibe como WakeupException
            }
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long logStart = consumer.position(tp);
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            Pipeline pipeline = new Pipeline(cfg.cluster(), Build.VERSION, checkpoint, end, sink);
            LOG.info("[{}] _schemas: log-start={} fin={}; {}", cfg.cluster(), logStart, end, pipeline.describe());
            boolean caughtUp = false;
            while (stopAtEnd ? consumer.position(tp) < end : !stop.requested()) {
                for (ConsumerRecord<String, String> rec : consumer.poll(Duration.ofSeconds(1))) {
                    pipeline.onRecord(SchemasRecordParser.parse(rec.offset(), rec.timestamp(), rec.key(), rec.value()));
                }
                pipeline.onPosition(consumer.position(tp));
                if (!caughtUp && !stopAtEnd && consumer.position(tp) >= end) {
                    caughtUp = true;
                    LOG.info("[{}] catch-up completo. En vivo.", cfg.cluster());
                    Readiness.live();
                }
            }
        }
    }
}
