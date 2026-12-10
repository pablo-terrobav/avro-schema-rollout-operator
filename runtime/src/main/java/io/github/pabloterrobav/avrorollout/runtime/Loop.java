package io.github.pabloterrobav.avrorollout.runtime;

/**
 * Modo "en vivo" de los procesos re-ejecutables (coordinador y notificador): repite un ciclo idempotente cada
 * {@code -Dloop.seconds} (5 por defecto) hasta Ctrl+C. Cada ciclo reconstruye su estado releyendo los topics
 * (D-81, D-97): no hay estado en memoria que pueda desincronizarse, a costa de releer; la versión eficiente
 * (leer solo la cola) es un pendiente (docs/diario/05 §9).
 */
public final class Loop {

    private Loop() {
    }

    /** En producción: hasta que se apague la JVM ({@code Ctrl+C}). */
    public static void every(String name, Settings settings, Runnable cycle) {
        every(name, settings, Stop.onShutdown(), cycle);
    }

    /**
     * Hasta que se pida {@code stop}. Un ciclo que falla no tumba el bucle: se reintenta en el siguiente. La parada no
     * corta un ciclo a medias: corta la espera entre ciclos.
     */
    public static void every(String name, Settings settings, Stop stop, Runnable cycle) {
        long seconds = settings.number("loop.seconds", 5);
        System.out.printf("%s en vivo: un ciclo cada %d s (Ctrl+C para parar)%n", name, seconds);
        while (!stop.requested()) {
            try {
                cycle.run();
                Readiness.live(); // tras el primer ciclo completo (los siguientes no cambian nada)
            } catch (RuntimeException e) {
                System.err.println(name + ": ciclo fallido, se reintenta: " + e.getMessage());
            }
            if (stop.sleep(java.time.Duration.ofSeconds(seconds))) {
                break;
            }
        }
        System.out.println(name + ": parado");
    }
}
