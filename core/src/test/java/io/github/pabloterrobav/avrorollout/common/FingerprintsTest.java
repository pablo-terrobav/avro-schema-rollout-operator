package io.github.pabloterrobav.avrorollout.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** H-02 (docs/diario/05 §6h): la huella estructural no distingue defaults; la de contenido sí. */
class FingerprintsTest {

    private static String rec(String fields) {
        return "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"t\",\"fields\":[" + fields + "]}";
    }

    private static final String ID = "{\"name\":\"id\",\"type\":\"string\"}";
    private static final String S_DEFAULT_RETAIL = "{\"name\":\"s\",\"type\":\"string\",\"default\":\"retail\"}";
    private static final String S_DEFAULT_BUSINESS = "{\"name\":\"s\",\"type\":\"string\",\"default\":\"business\"}";
    private static final String S_NO_DEFAULT = "{\"name\":\"s\",\"type\":\"string\"}";

    @Test
    void laHuellaEstructuralNoVeLosDefaults() {
        // Reproduce H-02: v1 y v3 tienen la misma huella estructural pero comportamientos de compatibilidad opuestos.
        var v1 = Fingerprints.of(rec(ID + "," + S_DEFAULT_RETAIL));
        var v2 = Fingerprints.of(rec(ID + "," + S_DEFAULT_BUSINESS));
        var v3 = Fingerprints.of(rec(ID + "," + S_NO_DEFAULT));
        assertEquals(v1.fingerprint(), v2.fingerprint());
        assertEquals(v1.fingerprint(), v3.fingerprint());
        assertEquals(v1.canonicalSchema(), v3.canonicalSchema());
    }

    @Test
    void laHuellaDeContenidoSiVeLosDefaults() {
        var v1 = Fingerprints.of(rec(ID + "," + S_DEFAULT_RETAIL));
        var v2 = Fingerprints.of(rec(ID + "," + S_DEFAULT_BUSINESS));
        var v3 = Fingerprints.of(rec(ID + "," + S_NO_DEFAULT));
        assertNotEquals(v1.contentFingerprint(), v2.contentFingerprint());
        assertNotEquals(v1.contentFingerprint(), v3.contentFingerprint());
        assertNotEquals(v2.contentFingerprint(), v3.contentFingerprint());
    }

    @Test
    void formatoYOrdenDeAtributosNoCambianLaHuellaDeContenido() {
        // El mismo esquema que experiments/06 registra en cdr (otro orden de atributos y espacios), sin el doc.
        String a = rec(ID + "," + S_DEFAULT_RETAIL);
        String b = "{ \"namespace\": \"t\", \"name\": \"R\", \"type\": \"record\",\n"
                + "  \"fields\": [ { \"type\": \"string\", \"name\": \"id\" },"
                + " { \"default\": \"retail\", \"type\": \"string\", \"name\": \"s\" } ] }";
        assertEquals(Fingerprints.of(a).contentFingerprint(), Fingerprints.of(b).contentFingerprint());
        assertEquals(Fingerprints.of(a).fingerprint(), Fingerprints.of(b).fingerprint());
    }

    @Test
    void elDocCambiaLaHuellaDeContenidoPeroNoLaEstructural() {
        // Contrapartida de ser estricta: un cambio de documentación ya produce otra huella de contenido.
        String plain = rec(ID);
        String documented = "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"t\",\"doc\":\"algo\",\"fields\":[" + ID + "]}";
        assertEquals(Fingerprints.of(plain).fingerprint(), Fingerprints.of(documented).fingerprint());
        assertNotEquals(Fingerprints.of(plain).contentFingerprint(), Fingerprints.of(documented).contentFingerprint());
    }

    @Test
    void esquemaConReferenciaSinResolverUsaElTextoTalCual() {
        String withRef = "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"x\",\"type\":\"OtroTipoSinDefinir\"}]}";
        var f = Fingerprints.of(withRef);
        assertEquals(withRef, f.canonicalSchema());
        assertTrue(f.contentFingerprint().startsWith("sha256:"));
        assertEquals(f, Fingerprints.of(withRef), "estable para el mismo texto");
    }
}
