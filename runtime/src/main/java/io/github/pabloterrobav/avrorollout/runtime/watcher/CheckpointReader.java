package io.github.pabloterrobav.avrorollout.runtime.watcher;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.runtime.FactsReader;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.watcher.Checkpoint;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.SchemaFactType;

/** Lee el {@link Checkpoint} del Watcher de su propio topic de hechos (D-38): el máximo {@code sourcePosition} de este cluster. */
public final class CheckpointReader {

    private CheckpointReader() {
    }

    public static Checkpoint read(ProcessConfig cfg) {
        String prefix = "_schemas@" + cfg.cluster() + ":";
        List<SchemaFact> facts = new ArrayList<>();
        long[] offset = {Checkpoint.NONE};
        Set<String> snapshotIds = new HashSet<>();
        FactsReader.readAll(cfg, r -> {
            SchemaFact f = r.value();
            if (f == null || !cfg.cluster().equals(f.getHeader().getSource().getInstance())) {
                return;
            }
            String pos = f.getHeader().getSourcePosition();
            if (pos == null || !pos.startsWith(prefix)) {
                return;
            }
            facts.add(f);
            long off = Long.parseLong(pos.substring(prefix.length()));
            if (off > offset[0]) {
                offset[0] = off;
                snapshotIds.clear();
            }
            if (off == offset[0] && f.getHeader().getEventType() == SchemaFactType.STATE_OBSERVED) {
                snapshotIds.add(f.getHeader().getEventId());
            }
        });
        return offset[0] == Checkpoint.NONE ? Checkpoint.COLD : new Checkpoint(offset[0], snapshotIds, facts);
    }
}
