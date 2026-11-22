package io.github.pabloterrobav.avrorollout.rollout;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.OptionalInt;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.common.Fingerprints;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaParseException;
import platform.schemaecosystem.v1.rolloutevents.AckType;

/**
 * La comprobación de un ack (acuerdo A-3, docs/diario/07 §3.5): {@code VERIFIED} se comprueba con el esquema del lector,
 * {@code NOT_AFFECTED} exige justificación y {@code DECLARED} se acepta tal cual.
 */
public final class AckVerifier {

    /** @param readerContentFingerprint huella del lector (solo {@code VERIFIED}); {@code reasons} vacío = aceptado */
    public record Verdict(String readerContentFingerprint, List<String> reasons) {
        public boolean accepted() {
            return reasons.isEmpty();
        }
    }

    /** Las versiones contra las que se comprueba un {@code VERIFIED} y por qué esas (para mostrarlo a la persona). */
    public record Writers(List<Existing> versions, String basis) {
    }

    private AckVerifier() {
    }

    /**
     * C-1 (docs/diario/07 §8.2): un lector {@code VERIFIED} tiene que leer lo que de verdad le puede llegar, no todas las
     * versiones vivas del SR (eso es el exceso de las {@code _TRANSITIVE}).
     *
     * <ul>
     *   <li>Si el wire ha visto el subject: de su <b>suelo</b> (la versión más baja que sigue en los topics) a la
     *       anunciada, ambas incluidas. Se toman todas las del rango, no solo las muestreadas: el sampler mira los
     *       últimos registros y una intermedia puede estar más atrás.</li>
     *   <li>Si no hay datos del wire: la anunciada y la anterior, lo mínimo que tiene sentido.</li>
     * </ul>
     *
     * @param known     versiones conocidas del subject (también las soft-deleted: pueden seguir en los topics)
     * @param announced la versión anunciada por el rollout
     * @param wireFloor el suelo observado en el wire, si lo hay
     */
    public static Writers writersFor(List<Existing> known, int announced, OptionalInt wireFloor) {
        List<Existing> sorted = known.stream().sorted(Comparator.comparingInt(Existing::version)).toList();
        if (wireFloor.isPresent() && wireFloor.getAsInt() <= announced) {
            int floor = wireFloor.getAsInt();
            return new Writers(sorted.stream().filter(e -> e.version() >= floor && e.version() <= announced).toList(),
                    "del suelo del wire (v%d) a la anunciada (v%d)".formatted(floor, announced));
        }
        List<Existing> out = new ArrayList<>();
        sorted.stream().filter(e -> e.version() < announced).reduce((a, b) -> b).ifPresent(out::add);
        sorted.stream().filter(e -> e.version() == announced).findFirst().ifPresent(out::add);
        String basis = wireFloor.isPresent()
                ? "el suelo del wire (v%d) va por delante de la anunciada: la anunciada (v%d) y la anterior"
                        .formatted(wireFloor.getAsInt(), announced)
                : "sin datos del wire: la anunciada (v%d) y la anterior".formatted(announced);
        return new Writers(out, basis);
    }

    /** @param writers las versiones contra las que se comprueba un {@code VERIFIED} */
    public static Verdict verify(AckType type, String readerSchemaText, String justification, List<Existing> writers) {
        String readerFp = null;
        List<String> reasons = new ArrayList<>();
        switch (type) {
            case VERIFIED -> {
                Schema reader = parse(readerSchemaText);
                if (reader == null) {
                    reasons.add("el esquema del lector no se puede leer (¿falta o tiene referencias?)");
                } else {
                    readerFp = Fingerprints.of(readerSchemaText).contentFingerprint();
                    for (Existing w : writers) {
                        for (var i : SchemaCompatibility.checkReaderWriterCompatibility(reader, w.schema())
                                .getResult().getIncompatibilities()) {
                            reasons.add("no lee la v%d: %s en %s".formatted(w.version(), i.getType(), i.getLocation()));
                        }
                    }
                }
            }
            case NOT_AFFECTED -> {
                if (justification == null || justification.isBlank()) {
                    reasons.add("NOT_AFFECTED exige una justificación");
                }
            }
            case DECLARED -> { }
            default -> reasons.add("tipo de ack desconocido");
        }
        return new Verdict(readerFp, reasons);
    }

    private static Schema parse(String text) {
        if (text == null) {
            return null;
        }
        try {
            return new Schema.Parser().parse(text);
        } catch (SchemaParseException e) {
            return null;
        }
    }
}
