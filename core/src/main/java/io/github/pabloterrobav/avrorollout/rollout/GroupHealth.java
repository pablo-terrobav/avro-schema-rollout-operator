package io.github.pabloterrobav.avrorollout.rollout;

/** Salud de un participante tras liberar: lag en registros y si su group sigue vinculado al subject. */
public record GroupHealth(long lag, boolean attached) {
}
