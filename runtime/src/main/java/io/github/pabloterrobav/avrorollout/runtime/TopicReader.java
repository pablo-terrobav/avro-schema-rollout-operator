package io.github.pabloterrobav.avrorollout.runtime;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * La única forma de leer un topic de plataforma entero: con {@code assign()} (sin consumer group, D-41), todas las
 * particiones, desde el principio hasta el final que había al empezar. El estado de cada proceso es el fold de lo leído.
 */
public final class TopicReader {

    private static final Duration POLL = Duration.ofSeconds(2);

    private TopicReader() {
    }

    /**
     * Lee {@code topic} hasta el final y entrega cada registro a {@code sink}. <b>No cierra</b> el consumidor: quien
     * lo creó puede seguir leyendo en vivo desde donde se quedó. Devuelve cuántos registros leyó.
     */
    public static <V> int readToEnd(KafkaConsumer<String, V> consumer, String topic, Consumer<ConsumerRecord<String, V>> sink) {
        // Sin plazo propio: el de la conexión (default.api.timeout.ms; el operador lo baja, docs/diario/08 §7.9)
        List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        var end = consumer.endOffsets(partitions);
        int n = 0;
        while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
            for (ConsumerRecord<String, V> r : consumer.poll(POLL)) {
                sink.accept(r);
                n++;
            }
        }
        return n;
    }

    /**
     * Lee lo llegado a las particiones ya asignadas desde donde se quedó el consumidor hasta el final que hay ahora, y
     * se para ahí. Para ponerse al día antes de decidir algo en vivo: un solo {@code poll} corto no garantiza traerlo
     * todo (docs/diario/08 §9.14). Devuelve cuántos registros leyó.
     */
    public static <V> int catchUp(org.apache.kafka.clients.consumer.Consumer<String, V> consumer,
                                  Consumer<ConsumerRecord<String, V>> sink) {
        var partitions = consumer.assignment();
        var end = consumer.endOffsets(partitions);
        int n = 0;
        while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
            for (ConsumerRecord<String, V> r : consumer.poll(POLL)) {
                sink.accept(r);
                n++;
            }
        }
        return n;
    }

    /** {@link #readToEnd} con un consumidor de usar y tirar: lo cierra al terminar. */
    public static <V> int readAll(KafkaConsumer<String, V> consumer, String topic, Consumer<ConsumerRecord<String, V>> sink) {
        try (consumer) {
            return readToEnd(consumer, topic, sink);
        }
    }

    /** Los valores no nulos de un topic entero, en orden de lectura (dentro de cada partición, el orden del log). */
    public static <V> List<V> values(KafkaConsumer<String, V> consumer, String topic) {
        List<V> out = new ArrayList<>();
        readAll(consumer, topic, r -> {
            if (r.value() != null) {
                out.add(r.value());
            }
        });
        return out;
    }

    /** {@link #values} sin cerrar el consumidor (para seguir en vivo después). */
    public static <V> List<V> valuesToEnd(KafkaConsumer<String, V> consumer, String topic) {
        List<V> out = new ArrayList<>();
        readToEnd(consumer, topic, r -> {
            if (r.value() != null) {
                out.add(r.value());
            }
        });
        return out;
    }
}
