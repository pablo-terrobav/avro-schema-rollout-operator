package io.github.pabloterrobav.avrorollout.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

/** Casos de compatibilidad verificados con Avro real a lo largo del proyecto (docs/diario/02, docs/diario/05). */
class CompatibilityClassifierTest {

    private static Schema rec(String fields) {
        return new Schema.Parser().parse(
                "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"t\",\"fields\":[" + fields + "]}");
    }

    private static final String ID = "{\"name\":\"id\",\"type\":\"string\"}";

    private static ChangeClass classify(Schema candidate, Schema previous) {
        return CompatibilityClassifier.classify(candidate, List.of(new Existing(1, previous))).changeClass();
    }

    @Test
    void esquemaIdenticoEsFull() {
        assertEquals(ChangeClass.FULL, classify(rec(ID), rec(ID)));
    }

    @Test
    void anadirCampoConDefaultEsFull() {
        assertEquals(ChangeClass.FULL, classify(
                rec(ID + ",{\"name\":\"c\",\"type\":\"string\",\"default\":\"EUR\"}"), rec(ID)));
    }

    @Test
    void anadirCampoSinDefaultEsForwardOnly() {
        // El lector nuevo no puede leer datos viejos (le falta el campo); el viejo ignora el campo extra.
        assertEquals(ChangeClass.FORWARD_ONLY, classify(rec(ID + ",{\"name\":\"c\",\"type\":\"string\"}"), rec(ID)));
    }

    @Test
    void quitarCampoSinDefaultEsBackwardOnly() {
        // Es el caso que motiva el proyecto: los consumidores deben dejar de leer el campo antes.
        assertEquals(ChangeClass.BACKWARD_ONLY, classify(rec(ID), rec(ID + ",{\"name\":\"legacy\",\"type\":\"string\"}")));
    }

    @Test
    void quitarCampoConDefaultEsFull() {
        assertEquals(ChangeClass.FULL, classify(rec(ID),
                rec(ID + ",{\"name\":\"legacy\",\"type\":\"string\",\"default\":\"n/a\"}")));
    }

    @Test
    void hacerUnCampoNullableEsBackwardOnly() {
        // El caso que el usuario señaló en la sesión 2: string -> [null,string].
        assertEquals(ChangeClass.BACKWARD_ONLY, classify(
                rec("{\"name\":\"x\",\"type\":[\"null\",\"string\"],\"default\":null}"),
                rec("{\"name\":\"x\",\"type\":\"string\"}")));
    }

    @Test
    void promocionDeTipoIntALongEsBackwardOnly() {
        assertEquals(ChangeClass.BACKWARD_ONLY, classify(
                rec("{\"name\":\"n\",\"type\":\"long\"}"), rec("{\"name\":\"n\",\"type\":\"int\"}")));
    }

    @Test
    void cambiarElTipoAIncompatibleEsBreaking() {
        assertEquals(ChangeClass.BREAKING, classify(
                rec("{\"name\":\"n\",\"type\":\"string\"}"), rec("{\"name\":\"n\",\"type\":\"int\"}")));
    }

    @Test
    void simboloNuevoDeEnumSinDefaultEsBackwardOnly() {
        String old = "{\"name\":\"e\",\"type\":{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"B\"]}}";
        String nuevo = "{\"name\":\"e\",\"type\":{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"B\",\"C\"]}}";
        assertEquals(ChangeClass.BACKWARD_ONLY, classify(rec(nuevo), rec(old)));
    }

    @Test
    void simboloNuevoDeEnumConDefaultDeEnumEsFull() {
        String old = "{\"name\":\"e\",\"type\":{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"B\"],\"default\":\"A\"}}";
        String nuevo = "{\"name\":\"e\",\"type\":{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"B\",\"C\"],\"default\":\"A\"}}";
        assertEquals(ChangeClass.FULL, classify(rec(nuevo), rec(old)));
    }

    @Test
    void cambiarSoloElDefaultNoAfectaALaCompatibilidad() {
        assertEquals(ChangeClass.FULL, classify(
                rec("{\"name\":\"s\",\"type\":\"string\",\"default\":\"b\"}"),
                rec("{\"name\":\"s\",\"type\":\"string\",\"default\":\"a\"}")));
    }

    @Test
    void sinVersionesPreviasEsFull() {
        Classification c = CompatibilityClassifier.classify(rec(ID), List.of());
        assertEquals(ChangeClass.FULL, c.changeClass());
        assertTrue(c.comparedWith().isEmpty());
    }

    @Test
    void losMotivosIndicanVersionYRuta() {
        Classification c = CompatibilityClassifier.classify(
                rec(ID), List.of(new Existing(3, rec(ID + ",{\"name\":\"legacy\",\"type\":\"string\"}"))));
        assertTrue(c.backward().ok());
        assertFalse(c.forward().ok());
        String reason = c.forward().reasons().get(0);
        assertTrue(reason.contains("v3") && reason.contains("legacy"), reason);
    }

    @Test
    void contraTodasDetectaLoQueUnaSolaComparacionNoVe() {
        // El motivo del clasificador (docs/diario/01 §3.1): con FORWARD no transitivo el SR solo compara con la última.
        Schema v1 = rec(ID + ",{\"name\":\"legacy\",\"type\":\"string\"}");        // legacy obligatorio
        Schema v2 = rec(ID + ",{\"name\":\"legacy\",\"type\":\"string\",\"default\":\"n/a\"}"); // pasa a tener default
        Schema v3 = rec(ID);                                                         // legacy desaparece
        assertEquals(ChangeClass.FULL, CompatibilityClassifier.classify(v3, List.of(new Existing(2, v2))).changeClass(),
                "frente a la anterior (v2), quitar un campo con default es FULL");
        Classification all = CompatibilityClassifier.classify(v3, List.of(new Existing(1, v1), new Existing(2, v2)));
        assertEquals(ChangeClass.BACKWARD_ONLY, all.changeClass(), "frente a todas, v1 no puede leer v3");
        assertFalse(all.forward().ok());
    }
}
