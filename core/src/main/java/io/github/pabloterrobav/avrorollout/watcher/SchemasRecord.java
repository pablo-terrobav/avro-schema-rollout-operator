package io.github.pabloterrobav.avrorollout.watcher;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Un record del topic {@code _schemas} ya parseado.
 *
 * <p>Formato verificado en el laboratorio (docs/diario/05, Fase 1): la clave es un JSON con
 * {@code keytype} (SCHEMA, CONFIG, MODE, DELETE_SUBJECT, CLEAR_SUBJECT, NOOP), {@code subject}
 * (ausente en la config global) y {@code version} (solo SCHEMA). El valor es JSON o null (tombstone).
 *
 * @param offset    offset en {@code _schemas} (partición única)
 * @param timestamp timestamp del record (momento del registro en el SR)
 * @param keyType   tipo de record según la clave
 * @param subject   subject afectado, o null si es global
 * @param version   versión (solo para SCHEMA), o null
 * @param value     valor JSON, o null si es un tombstone
 */
public record SchemasRecord(long offset, long timestamp, String keyType, String subject,
                            Integer version, JsonNode value) {

    public boolean isTombstone() {
        return value == null || value.isNull();
    }
}
