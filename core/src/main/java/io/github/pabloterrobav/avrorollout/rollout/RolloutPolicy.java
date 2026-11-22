package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Duration;

/**
 * Política del coordinador (docs/diario/03 §10). Los valores por defecto son los que propone el diseño.
 *
 * @param minNoticeBusinessDays preaviso mínimo entre la petición y la fecha D
 * @param requiresApproval      si es {@code false}, la petición se aprueba sola ({@code approvedBy = policy:auto})
 * @param monitoringWindow      cuánto dura la monitorización tras liberar antes de completar solo
 * @param lagThreshold          lag (registros) a partir del cual un participante es una anomalía
 */
public record RolloutPolicy(int minNoticeBusinessDays, boolean requiresApproval, Duration monitoringWindow,
                            long lagThreshold) {

    public RolloutPolicy(int minNoticeBusinessDays, boolean requiresApproval) {
        this(minNoticeBusinessDays, requiresApproval, Duration.ofHours(24), 1000);
    }

    public static RolloutPolicy defaults() {
        return new RolloutPolicy(10, false);
    }
}
