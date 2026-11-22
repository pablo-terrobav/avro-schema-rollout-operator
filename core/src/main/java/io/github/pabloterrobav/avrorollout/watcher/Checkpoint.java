package io.github.pabloterrobav.avrorollout.watcher;

import java.util.List;
import java.util.Set;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/**
 * Checkpoint sin estado externo (D-38): la última posición de {@code _schemas} ya publicada se
 * deduce del propio topic de hechos (lo lee {@code io.github.pabloterrobav.avrorollout.runtime.watcher.CheckpointReader}), leyendo el máximo {@code sourcePosition} de este cluster.
 *
 * <p>Es correcto porque el Watcher publica de forma síncrona y en orden (D-43): si el hecho del
 * offset N está escrito, todos los anteriores también.
 *
 * <p>Excepción: una foto ({@code STATE_OBSERVED}, D-48) son varios hechos con la misma posición.
 * Si el máximo es una foto, puede haber quedado a medias (caída durante la emisión): el Watcher
 * la recalcula en esa posición y publica solo los hechos cuyo {@code eventId} (determinista) falte.
 *
 * @param offset      último offset de {@code _schemas} publicado, o {@link #NONE}
 * @param snapshotIds eventIds de la foto publicada en ese offset (vacío si no es una foto)
 * @param facts       hechos de este cluster ya publicados, en orden por clave: con ellos se siembra
 *                    el estado en un arranque en caliente (D-59)
 */
public record Checkpoint(long offset, Set<String> snapshotIds, List<SchemaFact> facts) {

    public static final long NONE = -1L;
    public static final Checkpoint COLD = new Checkpoint(NONE, Set.of(), List.of());

    public boolean cold() {
        return offset == NONE;
    }

    public boolean snapshot() {
        return !snapshotIds.isEmpty();
    }
}
