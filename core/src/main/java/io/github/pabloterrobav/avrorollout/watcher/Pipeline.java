package io.github.pabloterrobav.avrorollout.watcher;

import java.time.Clock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lógica del Watcher v0.3 sin Kafka: decide qué publicar para cada record de {@code _schemas}.
 * {@link Main} le pasa los records y la posición del consumidor; los tests le pasan volcados reales.
 *
 * <ul>
 *   <li><b>En frío:</b> reconstruye el estado con {@code _schemas} sin emitir transiciones y, al
 *       llegar al fin del catch-up, emite una foto ({@code STATE_OBSERVED}, D-48).</li>
 *   <li><b>En caliente:</b> siembra el estado con los hechos ya publicados (D-59) e ignora los
 *       records hasta el checkpoint: el {@code from} de cada transición sale de lo último publicado,
 *       aunque el cleaner haya borrado records de {@code _schemas} (H-01).</li>
 *   <li><b>Checkpoint en una foto:</b> la recalcula con {@code _schemas} en una proyección aparte y
 *       publica solo los hechos que falten (D-50).</li>
 *   <li><b>Después del checkpoint:</b> una transición por record; si faltan offsets, antes publica
 *       un {@code SOURCE_GAP_DETECTED} (D-60).</li>
 * </ul>
 */
public final class Pipeline {

    private static final Logger LOG = LoggerFactory.getLogger(Pipeline.class);

    private final String cluster;
    private final Checkpoint checkpoint;
    private final Consumer<SchemasProjection.KeyedFact> sink;
    private final SchemasProjection projection;
    /** Proyección que construye la foto: la principal en frío, una aparte para completar una foto. */
    private final SchemasProjection builder;
    private final long snapshotAt;
    private final long publishedUpTo;
    private boolean snapshotPending;
    private long expected;
    private final Clock clock;

    /** Con el reloj del sistema. */
    public Pipeline(String cluster, String version, Checkpoint checkpoint, long end,
                    Consumer<SchemasProjection.KeyedFact> sink) {
        this(cluster, version, checkpoint, end, sink, Clock.systemUTC());
    }

    /**
     * @param end   offset final de {@code _schemas} al arrancar (fin del catch-up)
     * @param clock de dónde sale el {@code observedAt} de los hechos (el núcleo no lee la hora por su cuenta)
     */
    public Pipeline(String cluster, String version, Checkpoint checkpoint, long end,
                    Consumer<SchemasProjection.KeyedFact> sink, Clock clock) {
        this.clock = clock;
        this.cluster = cluster;
        this.checkpoint = checkpoint;
        this.sink = sink;
        this.projection = new SchemasProjection(cluster, version);
        checkpoint.facts().forEach(projection::seed);
        this.builder = checkpoint.cold() ? projection
                : checkpoint.snapshot() ? new SchemasProjection(cluster, version) : null;
        this.snapshotAt = checkpoint.cold() ? end - 1
                : checkpoint.snapshot() ? checkpoint.offset() : Checkpoint.NONE;
        this.publishedUpTo = Math.max(checkpoint.offset(), snapshotAt);
        this.snapshotPending = snapshotAt >= 0;
        this.expected = publishedUpTo + 1;
    }

    public String describe() {
        return "estado sembrado con %d hechos; foto en %s; transiciones desde %d".formatted(
                checkpoint.facts().size(), snapshotPending ? snapshotAt : "-", publishedUpTo + 1);
    }

    public void onRecord(SchemasRecord r) {
        if (snapshotPending && r.offset() > snapshotAt) {
            emitSnapshot();
        }
        if (r.offset() <= publishedUpTo) {
            if (builder != null && r.offset() <= snapshotAt) {
                builder.apply(r, clock.instant()); // solo estado: nada que publicar
            }
            return;
        }
        if (r.offset() > expected) {
            LOG.warn("[{}] hueco en _schemas: faltan los offsets {}-{} (compactados con el Watcher parado)",
                    cluster, expected, r.offset() - 1);
            sink.accept(projection.gap(expected, r.offset() - 1, r.timestamp(), clock.instant()));
        }
        expected = r.offset() + 1;
        projection.apply(r, clock.instant()).forEach(sink);
    }

    /** Posición del consumidor tras un poll: emite la foto si ya se ha pasado su offset. */
    public void onPosition(long position) {
        if (snapshotPending && position > snapshotAt) {
            emitSnapshot();
        }
    }

    private void emitSnapshot() {
        for (SchemasProjection.KeyedFact kf : builder.snapshot(snapshotAt, clock.instant())) {
            if (!checkpoint.snapshotIds().contains(kf.fact().getHeader().getEventId())) {
                sink.accept(kf);
                if (builder != projection) {
                    projection.seed(kf.fact());
                }
            }
        }
        snapshotPending = false;
    }
}
