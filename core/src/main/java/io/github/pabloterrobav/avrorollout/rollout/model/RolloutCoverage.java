package io.github.pabloterrobav.avrorollout.rollout.model;

import java.time.Instant;
import java.util.Optional;

/**
 * ¿Había un rollout aprobado cubriendo este subject en este instante? Lo implementa la capa de coordinación
 * ({@code io.github.pabloterrobav.avrorollout.rollout.model.RolloutLedger}); el motor de evaluación solo conoce esta interfaz, para que los dos paquetes
 * no dependan el uno del otro.
 */
public interface RolloutCoverage {

    /** @return el rolloutId del rollout aprobado y aún abierto en {@code at}, si lo hay */
    Optional<String> activeRollout(String subjectName, Instant at);

    /**
     * ¿Había en {@code at} un rollout que anunciara esa versión del subject y hubiera llegado a READY (consumidores
     * listos)? Es lo que autoriza a usarla en el wire. Una vez COMPLETED sigue valiendo (un tenant nuevo puede
     * estrenarla meses después); un rollout cancelado o revertido solo vale hasta que se cerró.
     */
    default Optional<String> readyRollout(String subjectName, int version, Instant at) {
        return Optional.empty();
    }

    RolloutCoverage NONE = (subject, at) -> Optional.empty();
}
