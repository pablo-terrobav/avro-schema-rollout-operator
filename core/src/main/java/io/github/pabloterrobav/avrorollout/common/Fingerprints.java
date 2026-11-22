package io.github.pabloterrobav.avrorollout.common;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.apache.avro.Schema;
import org.apache.avro.SchemaNormalization;
import org.apache.avro.SchemaParseException;

/**
 * Huellas de un esquema. Hay dos y no son intercambiables (H-02, docs/diario/05 §6h):
 * <ul>
 *   <li>{@code fingerprint}: SHA-256 de la Parsing Canonical Form de Avro. Es una identidad
 *       <em>estructural</em>: descarta {@code default}, {@code doc}, {@code aliases} y
 *       {@code logicalType}, así que dos esquemas con distinto default tienen la misma huella.</li>
 *   <li>{@code contentFingerprint}: SHA-256 de {@code Schema.toString()}, que conserva todo lo que
 *       Avro entiende (defaults, doc, propiedades). Dos esquemas con la misma huella de contenido son
 *       el mismo contrato, también entre clusters. No depende del formato ni del orden de atributos
 *       del texto original.</li>
 * </ul>
 * Ambas son independientes del schema id, que no es comparable entre Schema Registry (docs/diario/04, §3).
 */
public final class Fingerprints {

    private Fingerprints() {
    }

    public record Canonical(String canonicalSchema, String fingerprint, String contentFingerprint) {
    }

    public static Canonical of(String schemaText) {
        String canonical;
        String content;
        try {
            Schema parsed = new Schema.Parser().parse(schemaText);
            canonical = SchemaNormalization.toParsingForm(parsed);
            content = parsed.toString();
        } catch (SchemaParseException e) {
            // Esquemas con referencias a otros subjects no se pueden parsear aislados:
            // se usa el texto tal cual (las huellas siguen siendo estables para ese texto).
            canonical = schemaText;
            content = schemaText;
        }
        return new Canonical(canonical, "sha256:" + sha256(canonical), "sha256:" + sha256(content));
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
