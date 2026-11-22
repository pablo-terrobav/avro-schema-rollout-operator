package io.github.pabloterrobav.avrorollout.common;

import java.util.ArrayList;
import java.util.List;
import io.github.pabloterrobav.avrorollout.common.ChangeClass;
import io.github.pabloterrobav.avrorollout.common.Classification;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.Incompatibility;

/**
 * Clasificador determinista de cambios de esquema (docs/diario/01 §3.1). Sin E/S: recibe esquemas.
 *
 * <p>Usa la implementación de referencia de Avro ({@link SchemaCompatibility}), la misma librería
 * que usa el Schema Registry de Confluent para sus comprobaciones. Compara el candidato con
 * <em>todos</em> los esquemas que se le pasen: con compatibilidad no transitiva el SR solo mira la
 * última versión, y este clasificador sirve para detectar lo que ese modo no ve (docs/diario/01 §3.1).
 */
public final class CompatibilityClassifier {

    /** Un esquema existente, con su número de versión en el subject. */
    public record Existing(int version, Schema schema) {
    }

    private CompatibilityClassifier() {
    }

    /**
     * @param candidate esquema nuevo
     * @param existing  esquemas contra los que se compara (p. ej. las versiones vivas, o solo la anterior)
     */
    public static Classification classify(Schema candidate, List<Existing> existing) {
        List<String> backwardReasons = new ArrayList<>();
        List<String> forwardReasons = new ArrayList<>();
        for (Existing e : existing) {
            // backward: lector = candidato, escritor = existente
            collect(backwardReasons, e.version(),
                    SchemaCompatibility.checkReaderWriterCompatibility(candidate, e.schema()));
            // forward: lector = existente, escritor = candidato
            collect(forwardReasons, e.version(),
                    SchemaCompatibility.checkReaderWriterCompatibility(e.schema(), candidate));
        }
        boolean backwardOk = backwardReasons.isEmpty();
        boolean forwardOk = forwardReasons.isEmpty();
        return new Classification(
                ChangeClass.of(backwardOk, forwardOk),
                new Classification.Direction(backwardOk, List.copyOf(backwardReasons)),
                new Classification.Direction(forwardOk, List.copyOf(forwardReasons)),
                existing.stream().map(Existing::version).toList());
    }

    private static void collect(List<String> reasons, int version,
                                SchemaCompatibility.SchemaPairCompatibility pair) {
        for (Incompatibility i : pair.getResult().getIncompatibilities()) {
            reasons.add("v%d %s en %s: %s".formatted(version, i.getType(), i.getLocation(), i.getMessage()));
        }
    }
}
