package io.github.pabloterrobav.avrorollout.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.Settings;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

/** Un cluster de Kafka que no responde es un «aún no», no un error (docs/diario/08, fase 7, paso 7.1). */
class GovernancesTest {

    @Test
    void kafkaQueNoRespondeEsNotReady() {
        var e = assertThrows(Governances.NotReady.class, () -> Governances.kafka("cdr", () -> {
            throw new TimeoutException("Timeout expired while fetching topic metadata");
        }));
        assertTrue(e.getMessage().startsWith("sin conexión con el Kafka de cdr: "), e.getMessage());
    }

    @Test
    void tambienSiVieneEnvuelto() {
        assertThrows(Governances.NotReady.class, () -> Governances.kafka("cdr", () -> {
            throw new IllegalStateException("no se pudo leer", new KafkaException("Failed to construct kafka consumer"));
        }));
    }

    @Test
    void losDemasErroresSiguenSiendoErrores() {
        assertThrows(IllegalArgumentException.class, () -> Governances.kafka("cdr", () -> {
            throw new IllegalArgumentException("fecha mal escrita");
        }));
    }

    @Test
    void siKafkaRespondeDevuelveElResultado() {
        assertEquals("ok", Governances.kafka("cdr", () -> "ok"));
    }

    // ---- el fallo recordado (§7.9): con el Kafka de un cluster caído, los demás recursos no esperan en cola --------

    private final long[] now = {1_000_000};
    private final AtomicInteger calls = new AtomicInteger();

    private Governances.Connection cdr() {
        var cfg = new ProcessConfig("cdr", new Properties(), "http://sr", "_schemas", "cdr.platform.schemafacts.v1",
                new Settings(new Properties()));
        return new Governances.Connection("1", cfg, () -> now[0]);
    }

    private String caido() {
        calls.incrementAndGet();
        throw new TimeoutException("Timeout expired while fetching topic metadata");
    }

    private String responde() {
        calls.incrementAndGet();
        return "ok";
    }

    @Test
    void trasUnFalloLosDemasNoVuelvenAIntentarlo() {
        var c = cdr();
        var primero = assertThrows(Governances.NotReady.class, () -> c.call(this::caido));
        now[0] += Governances.FAILURE_MILLIS - 1;
        var segundo = assertThrows(Governances.NotReady.class, () -> c.call(this::responde));
        assertEquals(1, calls.get(), "dentro del plazo no se llama a Kafka");
        assertEquals(primero.getMessage(), segundo.getMessage());
    }

    @Test
    void pasadoElPlazoSeVuelveAIntentarYUnExitoLoOlvida() {
        var c = cdr();
        assertThrows(Governances.NotReady.class, () -> c.call(this::caido));
        now[0] += Governances.FAILURE_MILLIS;
        assertEquals("ok", c.call(this::responde));
        assertThrows(Governances.NotReady.class, () -> c.call(this::caido));
        assertEquals("ok", Governances.kafka("cdr", this::responde), "otra conexión no se entera");
        assertEquals(4, calls.get());
    }

    @Test
    void losErroresQueNoSonDeKafkaNoSeRecuerdan() {
        var c = cdr();
        assertThrows(IllegalArgumentException.class, () -> c.call(() -> {
            throw new IllegalArgumentException("fecha mal escrita");
        }));
        assertEquals("ok", c.call(this::responde));
    }
}
