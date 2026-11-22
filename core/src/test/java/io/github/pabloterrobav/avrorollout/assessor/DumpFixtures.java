package io.github.pabloterrobav.avrorollout.assessor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import io.github.pabloterrobav.avrorollout.watcher.SchemasRecord;
import io.github.pabloterrobav.avrorollout.watcher.SchemasRecordParser;

/** Lee los volcados reales de _schemas de src/test/resources (formato de kafka-console-consumer). */
final class DumpFixtures {

    private DumpFixtures() {
    }

    static List<SchemasRecord> records(String resource) throws IOException {
        List<SchemasRecord> out = new ArrayList<>();
        try (var in = DumpFixtures.class.getResourceAsStream(resource)) {
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (line.isBlank() || line.startsWith("#")) {
                    continue;
                }
                String[] p = line.split(" \\| ", 4);
                long ts = Long.parseLong(p[0].substring("CreateTime:".length()));
                long offset = Long.parseLong(p[1].substring("Offset:".length()));
                out.add(SchemasRecordParser.parse(offset, ts, p[2], p[3].equals("null") ? null : p[3]));
            }
        }
        return out;
    }
}
