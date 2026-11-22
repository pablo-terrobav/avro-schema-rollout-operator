package io.github.pabloterrobav.avrorollout.common;

import java.util.List;

/**
 * Resultado de comparar un esquema candidato con uno o varios esquemas existentes.
 *
 * @param changeClass  clase del cambio
 * @param backward     ¿el candidato puede leer lo escrito con cada esquema existente?
 * @param forward      ¿cada esquema existente puede leer lo escrito con el candidato?
 * @param comparedWith versiones con las que se comparó (vacío si no había ninguna)
 */
public record Classification(ChangeClass changeClass, Direction backward, Direction forward,
                             List<Integer> comparedWith) {

    /**
     * @param ok      cumple la dirección frente a todos los esquemas comparados
     * @param reasons motivos de incompatibilidad, con la versión y la ruta dentro del esquema
     */
    public record Direction(boolean ok, List<String> reasons) {
    }
}
