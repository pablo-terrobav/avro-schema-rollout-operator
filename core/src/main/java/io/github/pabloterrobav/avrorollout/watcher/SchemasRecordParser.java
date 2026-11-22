package io.github.pabloterrobav.avrorollout.watcher;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/** Convierte clave/valor crudos de {@code _schemas} (JSON en texto) en {@link SchemasRecord}. */
public final class SchemasRecordParser {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private SchemasRecordParser() {
    }

    public static SchemasRecord parse(long offset, long timestamp, String rawKey, String rawValue) {
        try {
            JsonNode key = MAPPER.readTree(rawKey);
            JsonNode value = rawValue == null || rawValue.isEmpty() ? null : MAPPER.readTree(rawValue);
            return new SchemasRecord(
                    offset,
                    timestamp,
                    text(key, "keytype"),
                    text(key, "subject"),
                    key.hasNonNull("version") ? key.get("version").asInt() : null,
                    value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Record de _schemas no parseable en offset " + offset, e);
        }
    }

    private static String text(JsonNode node, String field) {
        return node.hasNonNull(field) ? node.get(field).asText() : null;
    }
}
