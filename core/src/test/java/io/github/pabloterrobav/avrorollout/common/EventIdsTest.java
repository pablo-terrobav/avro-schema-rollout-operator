package io.github.pabloterrobav.avrorollout.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class EventIdsTest {

    @Test
    void esUuidV5Determinista() {
        String a = EventIds.v5("bss/_schemas/17/VERSION_REGISTERED");
        assertEquals(a, EventIds.v5("bss/_schemas/17/VERSION_REGISTERED"));
        assertNotEquals(a, EventIds.v5("cdr/_schemas/17/VERSION_REGISTERED"));
        UUID u = UUID.fromString(a);
        assertEquals(5, u.version());
        assertEquals(2, u.variant());
    }

    @Test
    void coincideConElVectorDeReferenciaDelRfc() {
        // RFC 9562, apéndice A.4: UUIDv5 de "www.example.com" en el namespace DNS.
        assertEquals("2ed6657d-e927-568b-95e1-2665a8aea6a2",
                EventIds.v5With(UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8"), "www.example.com"));
    }
}
