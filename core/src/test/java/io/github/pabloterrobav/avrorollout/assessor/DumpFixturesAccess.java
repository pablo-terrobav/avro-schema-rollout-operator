package io.github.pabloterrobav.avrorollout.assessor;

import java.io.IOException;
import java.util.List;
import io.github.pabloterrobav.avrorollout.watcher.SchemasRecord;

/** Acceso público a los volcados reales para tests de otros paquetes. */
public final class DumpFixturesAccess {
    private DumpFixturesAccess() {
    }

    public static List<SchemasRecord> records(String resource) throws IOException {
        return DumpFixtures.records(resource);
    }
}
