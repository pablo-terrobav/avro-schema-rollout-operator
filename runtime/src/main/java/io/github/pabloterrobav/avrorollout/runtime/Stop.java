package io.github.pabloterrobav.avrorollout.runtime;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * La señal de parada de un proceso en vivo (docs/diario/08, fase 9, §9.3). Antes, cada modo en vivo se paraba con su
 * propio <i>shutdown hook</i>: solo se podía parar apagando la JVM, y un test no puede hacerlo.
 *
 * <ul>
 *   <li>En producción, {@link #onShutdown()}: se pide al apagar la JVM ({@code Ctrl+C}, {@code SIGTERM}), y el apagado
 *       espera hasta 10 s a que el hilo que la creó termine, como hacían los hooks de antes.</li>
 *   <li>En un test, {@link #manual()}: el proceso corre en un hilo y el test llama a {@link #request()}.</li>
 * </ul>
 *
 * <p>El proceso registra con {@link #onStop} lo que hay que hacer para cortar una espera ({@code consumer.wakeup()}),
 * consulta {@link #requested()} entre vueltas y duerme entre ciclos con {@link #sleep}, que se corta al pedir la parada.
 */
public final class Stop {

    private final CountDownLatch requested = new CountDownLatch(1);
    private final List<Runnable> actions = new CopyOnWriteArrayList<>();

    private Stop() {
    }

    /** Una señal que solo se pide a mano (tests). */
    public static Stop manual() {
        return new Stop();
    }

    /** Una señal que se pide al apagar la JVM; el apagado espera (hasta 10 s) a que termine el hilo que la crea. */
    public static Stop onShutdown() {
        Stop stop = new Stop();
        Thread owner = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stop.request();
            try {
                owner.join(10_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));
        return stop;
    }

    /** Pide la parada y ejecuta las acciones registradas. Pedirla otra vez no hace nada. */
    public void request() {
        if (requested.getCount() == 0) {
            return;
        }
        requested.countDown();
        actions.forEach(Stop::runQuietly);
    }

    public boolean requested() {
        return requested.getCount() == 0;
    }

    /** Lo que hay que hacer al parar (cortar un {@code poll}). Si ya se ha pedido, se hace ahora mismo. */
    public void onStop(Runnable action) {
        actions.add(action);
        if (requested()) {
            runQuietly(action);
        }
    }

    /** Duerme hasta {@code d} o hasta que se pida la parada. Devuelve {@code true} si se ha pedido. */
    public boolean sleep(Duration d) {
        try {
            return requested.await(d.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return true;
        }
    }

    private static void runQuietly(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            System.err.println("al parar: " + e.getMessage());
        }
    }
}
