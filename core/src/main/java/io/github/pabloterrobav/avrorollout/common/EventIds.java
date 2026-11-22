package io.github.pabloterrobav.avrorollout.common;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

/**
 * {@code eventId} determinista (UUIDv5, RFC 4122/9562): el mismo record de {@code _schemas}
 * produce siempre el mismo id, de modo que un replay no genera duplicados lógicos (docs/diario/04, §6).
 */
public final class EventIds {

    /** Namespace fijo del laboratorio para los hechos de {@code _schemas}. */
    private static final UUID NAMESPACE = UUID.fromString("6a3c2f7e-5b1d-4c8e-9f20-0d4b7a1e93c5");

    private EventIds() {
    }

    /** @param name p. ej. {@code bss/_schemas/17/VERSION_REGISTERED} */
    public static String v5(String name) {
        return v5With(NAMESPACE, name);
    }

    static String v5With(UUID namespace, String name) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            sha1.update(toBytes(namespace));
            byte[] hash = sha1.digest(name.getBytes(StandardCharsets.UTF_8));
            hash[6] = (byte) ((hash[6] & 0x0f) | 0x50); // versión 5
            hash[8] = (byte) ((hash[8] & 0x3f) | 0x80); // variante RFC 4122
            ByteBuffer bb = ByteBuffer.wrap(hash, 0, 16);
            return new UUID(bb.getLong(), bb.getLong()).toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] toBytes(UUID uuid) {
        return ByteBuffer.allocate(16)
                .putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits())
                .array();
    }
}
