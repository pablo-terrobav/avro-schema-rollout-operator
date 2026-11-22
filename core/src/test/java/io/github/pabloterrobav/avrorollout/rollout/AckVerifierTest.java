package io.github.pabloterrobav.avrorollout.rollout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.OptionalInt;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.rolloutevents.AckType;

/** C-1 (docs/diario/07 §8.2): contra qué versiones se comprueba un ack VERIFIED, y la comprobación misma (A-3). */
class AckVerifierTest {

    /** v1 exige {@code legacy}; v2 lo hace opcional; v3 lo quita (el cambio BACKWARD del rollout). */
    static final Existing V1 = v(1, """
            {"type":"record","name":"Q","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}""");
    static final Existing V2 = v(2, """
            {"type":"record","name":"Q","fields":[{"name":"id","type":"string"},
             {"name":"legacy","type":["null","string"],"default":null}]}""");
    static final Existing V3 = v(3, """
            {"type":"record","name":"Q","fields":[{"name":"id","type":"string"}]}""");
    /** Un lector que exige {@code legacy} obligatorio: lee v1, no lee v2 (puede venir null) ni v3 (no viene). */
    static final String READER_LEGACY = """
            {"type":"record","name":"Q","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}""";

    @Test
    void conSueloDelWireSeCompruebaDelSueloALaAnunciada() {
        var w = AckVerifier.writersFor(List.of(V3, V1, V2), 3, OptionalInt.of(2));

        assertEquals(List.of(2, 3), versions(w), "v1 ya no está en los topics: no se exige leerla");
        assertTrue(w.basis().contains("suelo del wire (v2)"));
    }

    @Test
    void elRangoIncluyeLasIntermediasAunqueElSamplerNoLasHayaVisto() {
        var w = AckVerifier.writersFor(List.of(V1, V2, V3), 3, OptionalInt.of(1));

        assertEquals(List.of(1, 2, 3), versions(w));
    }

    @Test
    void sinDatosDelWireLaAnunciadaYLaAnterior() {
        var w = AckVerifier.writersFor(List.of(V1, V2, V3), 3, OptionalInt.empty());

        assertEquals(List.of(2, 3), versions(w));
        assertTrue(w.basis().startsWith("sin datos del wire"));
    }

    @Test
    void sinDatosDelWireYSinAnteriorSoloLaAnunciada() {
        assertEquals(List.of(1), versions(AckVerifier.writersFor(List.of(V1), 1, OptionalInt.empty())));
    }

    @Test
    void unSueloPorEncimaDeLaAnunciadaNoDejaElRangoVacio() {
        // Raro (el wire ya va por delante), pero no puede acabar en "no hay nada que comprobar = aceptado"
        assertEquals(List.of(2, 3), versions(AckVerifier.writersFor(List.of(V1, V2, V3), 3, OptionalInt.of(4))));
    }

    @Test
    void unLectorPreparadoSeAceptaAunqueNoLeaUnaVersionQueYaNoCircula() {
        // Un lector que exige "legacy" con default... lee v2 y v3, pero no v1 si v1 lo trae con otro tipo
        Existing v1Int = v(1, """
                {"type":"record","name":"Q","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"int"}]}""");
        String reader = """
                {"type":"record","name":"Q","fields":[{"name":"id","type":"string"},
                 {"name":"legacy","type":["null","string"],"default":null}]}""";
        // Antes de C-1 se comprobaba contra todas las vivas del SR (v1, v2, v3) y este lector se rechazaba por v1
        assertFalse(AckVerifier.verify(AckType.VERIFIED, reader, null, List.of(v1Int, V2, V3)).accepted());
        // Con C-1, v1 ya no está en los topics (suelo v2): se acepta
        var writers = AckVerifier.writersFor(List.of(v1Int, V2, V3), 3, OptionalInt.of(2)).versions();
        assertTrue(AckVerifier.verify(AckType.VERIFIED, reader, null, writers).accepted());
    }

    @Test
    void unLectorQueNoLeeLaAnunciadaSeRechazaConElMotivo() {
        var v = AckVerifier.verify(AckType.VERIFIED, READER_LEGACY, null, List.of(V2, V3));

        assertFalse(v.accepted());
        assertTrue(v.reasons().stream().anyMatch(r -> r.startsWith("no lee la v3")), "" + v.reasons());
        assertTrue(v.readerContentFingerprint() != null);
    }

    @Test
    void notAffectedExigeJustificacionYDeclaredNo() {
        assertFalse(AckVerifier.verify(AckType.NOT_AFFECTED, null, " ", List.of()).accepted());
        assertTrue(AckVerifier.verify(AckType.NOT_AFFECTED, null, "solo replica bytes", List.of()).accepted());
        assertTrue(AckVerifier.verify(AckType.DECLARED, null, null, List.of()).accepted());
    }

    @Test
    void unLectorIlegibleSeRechaza() {
        assertFalse(AckVerifier.verify(AckType.VERIFIED, "{no es avro", null, List.of(V3)).accepted());
    }

    static Existing v(int version, String schema) {
        return new Existing(version, new Schema.Parser().parse(schema));
    }

    static List<Integer> versions(AckVerifier.Writers w) {
        return w.versions().stream().map(Existing::version).toList();
    }
}
