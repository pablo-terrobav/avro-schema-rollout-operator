package io.github.pabloterrobav.avrorollout.rollout;

/** Una orden que el coordinador no acepta: no se emite ningún evento. */
public final class RolloutRejectedException extends RuntimeException {
    public RolloutRejectedException(String message) {
        super(message);
    }
}
