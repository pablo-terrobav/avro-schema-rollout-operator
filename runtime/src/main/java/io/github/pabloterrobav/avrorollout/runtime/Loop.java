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

    public static void every(String name, Settings settings, Runnable cycle) {
        long seconds = settings.number("loop.seconds", 5);
        Thread main = Thread.currentThread();
        boolean[] stop = {false};
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stop[0] = true;
            main.interrupt();
            try {
                main.join(10_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));
        System.out.printf("%s en vivo: un ciclo cada %d s (Ctrl+C para parar)%n", name, seconds);
        while (!stop[0]) {
            try {
                cycle.run();
                Readiness.live(); // tras el primer ciclo completo (los siguientes no cambian nada)
            } catch (RuntimeException e) {
                System.err.println(name + ": ciclo fallido, se reintenta: " + e.getMessage());
            }
            try {
                Thread.sleep(seconds * 1000);
            } catch (InterruptedException e) {
                break;
            }
        }
        System.out.println(name + ": parado");
    }
}
