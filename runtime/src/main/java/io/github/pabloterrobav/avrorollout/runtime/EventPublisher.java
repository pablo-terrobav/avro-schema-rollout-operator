package io.github.pabloterrobav.avrorollout.runtime;

import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * La única forma de publicar eventos: envío <b>síncrono</b> (D-43: si el evento N está escrito, los anteriores también,
 * y el checkpoint o el fold que se deduce del topic es válido) y, si se le da el conjunto de lo ya publicado, sin
 * repetir un {@code eventId} (D-81: relanzar un proceso no duplica).
 */
public final class EventPublisher<V> implements AutoCloseable {

    private final Producer<String, V> producer;
    private final String topic;
    private final Set<String> published;
    private final Function<V, String> eventId;

    private EventPublisher(Producer<String, V> producer, String topic, Set<String> published, Function<V, String> eventId) {
        this.producer = producer;
        this.topic = topic;
        this.published = published;
        this.eventId = eventId;
    }

    /** Publica todo lo que se le pida: la deduplicación la hace quien llama (checkpoint, proyección). */
    public static <V> EventPublisher<V> to(Producer<String, V> producer, String topic) {
        return new EventPublisher<>(producer, topic, null, null);
    }

    /** No vuelve a publicar un {@code eventId} de {@code published}; añade ahí los que publica. */
    public EventPublisher<V> skipping(Set<String> published, Function<V, String> eventId) {
        return new EventPublisher<>(producer, topic, published, eventId);
    }

    /** Publica y espera la confirmación. Devuelve {@code null} si el evento ya estaba publicado. */
    public RecordMetadata publish(String key, V value) {
        if (published != null && !published.add(eventId.apply(value))) {
            return null;
        }
        try {
            return producer.send(new ProducerRecord<>(topic, key, value)).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("No se pudo publicar " + key + " en " + topic, e.getCause());
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
