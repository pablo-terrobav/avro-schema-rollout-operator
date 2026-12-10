package io.github.pabloterrobav.avrorollout.common;

/**
 * Versiones de los conjuntos de reglas que viajan en los eventos. Quien consume {@code assessments} (coordinador,
 * notificador) filtra por {@link #ASSESSMENTS}; por eso vive aquí y no dentro del motor de evaluación.
 */
public final class Rulesets {

    /**
     * Reglas del motor de evaluación (D-92: añadir reglas no la cambia; cambiar el significado de una, sí). 2: el cruce
     * con los rollouts (D-117). 3: las reglas de cambio deciden con {@code vsInUse} (C-2, docs/diario/08 §8).
     */
    public static final String ASSESSMENTS = "3";

    private Rulesets() {
    }
}
