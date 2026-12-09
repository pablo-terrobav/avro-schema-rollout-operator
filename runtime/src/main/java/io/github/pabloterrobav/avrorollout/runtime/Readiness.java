package io.github.pabloterrobav.avrorollout.runtime;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * «Este proceso ya está en vivo» como un fichero, para la {@code readinessProbe} de Kubernetes y el {@code healthcheck}
 * de Compose ({@code test -f}). Así la espera de las demostraciones no depende de líneas del log, que kubelet rota
 * (docs/diario/08, fase 7, §7.9).
 *
 * <p>Solo si la variable {@code AVRO_READY_FILE} dice dónde: fuera de un contenedor (los experimentos lanzan los
 * procesos en el host) no se escribe nada. El fichero dice «se puso al día al arrancar», no «sigue sano».
 */
public final class Readiness {

    public static final String ENV = "AVRO_READY_FILE";

    private static volatile boolean live;

    private Readiness() {
    }

    /** Al arrancar un proceso de larga duración: un fichero de un arranque anterior del mismo contenedor no vale. */
    public static void starting() {
        file().ifPresent(f -> {
            try {
                Files.deleteIfExists(f);
            } catch (IOException e) {
                System.err.println("no se pudo borrar " + f + ": " + e.getMessage());
            }
        });
    }

    /** El proceso se ha puesto al día (su primer ciclo o su catch-up). Solo la primera vez escribe. */
    public static void live() {
        if (live) {
            return;
        }
        live = true;
        file().ifPresent(f -> {
            try {
                Files.writeString(f, "en vivo\n");
            } catch (IOException e) {
                System.err.println("no se pudo escribir " + f + ": " + e.getMessage());
            }
        });
    }

    private static java.util.Optional<Path> file() {
        String v = System.getenv(ENV);
        return v == null || v.isBlank() ? java.util.Optional.empty() : java.util.Optional.of(Path.of(v));
    }
}
