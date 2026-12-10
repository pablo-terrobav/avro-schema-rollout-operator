package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** La señal de parada y el bucle de los modos en vivo (docs/diario/08, fase 9, §9.3). */
class StopTest {

    private static Settings everySecond() {
        Properties p = new Properties();
        p.setProperty("loop.seconds", "1");
        return new Settings(p);
    }

    @Test
    void pedirLaParadaEjecutaLasAccionesUnaSolaVez() {
        Stop stop = Stop.manual();
        AtomicInteger runs = new AtomicInteger();
        stop.onStop(runs::incrementAndGet);
        assertFalse(stop.requested());
        stop.request();
        stop.request();
        assertTrue(stop.requested());
        assertEquals(1, runs.get());
    }

    @Test
    void unaAccionRegistradaTrasLaParadaSeEjecutaAlMomento() {
        Stop stop = Stop.manual();
        stop.request();
        AtomicInteger runs = new AtomicInteger();
        stop.onStop(runs::incrementAndGet);
        assertEquals(1, runs.get());
    }

    @Test
    void laEsperaSeCortaAlPedirLaParada() throws Exception {
        Stop stop = Stop.manual();
        Thread t = new Thread(() -> stop.sleep(Duration.ofMinutes(1)));
        t.start();
        stop.request();
        t.join(2_000);
        assertFalse(t.isAlive());
    }

    @Test
    void elBucleSeParaSinEsperarAlSiguienteCiclo() {
        Stop stop = Stop.manual();
        AtomicInteger cycles = new AtomicInteger();
        assertTimeoutPreemptively(Duration.ofSeconds(3), () ->
                Loop.every("test", everySecond(), stop, () -> {
                    cycles.incrementAndGet();
                    stop.request(); // se pide durante el primer ciclo: el ciclo termina y el bucle sale
                }));
        assertEquals(1, cycles.get());
    }

    @Test
    void unCicloQueFallaNoTumbaElBucle() {
        Stop stop = Stop.manual();
        AtomicInteger cycles = new AtomicInteger();
        assertTimeoutPreemptively(Duration.ofSeconds(5), () ->
                Loop.every("test", everySecond(), stop, () -> {
                    if (cycles.incrementAndGet() == 1) {
                        throw new IllegalStateException("Kafka no responde (simulado)");
                    }
                    stop.request();
                }));
        assertEquals(2, cycles.get());
    }
}
