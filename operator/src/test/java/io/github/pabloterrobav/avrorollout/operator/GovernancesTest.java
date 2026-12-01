package io.github.pabloterrobav.avrorollout.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
}
