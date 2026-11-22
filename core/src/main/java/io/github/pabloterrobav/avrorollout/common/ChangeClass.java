package io.github.pabloterrobav.avrorollout.common;

/**
 * Clase de un cambio de esquema según en qué direcciones es compatible (docs/diario/01 §3.1, docs/diario/04 §7).
 *
 * <p>Las direcciones siguen la definición de Confluent y de Avro:
 * <ul>
 *   <li><b>backward</b>: el esquema <em>nuevo</em> (lector) puede leer datos escritos con el anterior.
 *       Los consumidores se actualizan <em>primero</em>.</li>
 *   <li><b>forward</b>: el esquema <em>anterior</em> (lector) puede leer datos escritos con el nuevo.
 *       El productor puede actualizarse primero.</li>
 * </ul>
 */
public enum ChangeClass {
    /** Compatible en las dos direcciones: cualquier orden de despliegue vale. */
    FULL,
    /** Solo backward: hay que actualizar a los consumidores antes de que el productor use el esquema nuevo. */
    BACKWARD_ONLY,
    /** Solo forward: el productor puede ir primero; los consumidores antiguos siguen funcionando. */
    FORWARD_ONLY,
    /** Ninguna de las dos: exige una nueva versión mayor del subject. */
    BREAKING;

    public static ChangeClass of(boolean backwardOk, boolean forwardOk) {
        if (backwardOk && forwardOk) {
            return FULL;
        }
        if (backwardOk) {
            return BACKWARD_ONLY;
        }
        return forwardOk ? FORWARD_ONLY : BREAKING;
    }
}
