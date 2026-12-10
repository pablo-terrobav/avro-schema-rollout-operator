package io.github.pabloterrobav.avrorollout.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** {@link TopicReader#catchUp}: ponerse al día aunque lo pendiente llegue repartido en varios poll (§9.14). */
class TopicReaderTest {

    static final TopicPartition TP = new TopicPartition("itx.platform.rolloutevents.v1", 0);

    static MockConsumer<String, String> consumerAt(long position, long end) {
        MockConsumer<String, String> c = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        c.assign(List.of(TP));
        c.updateBeginningOffsets(Map.of(TP, 0L));
        c.updateEndOffsets(Map.of(TP, end));
        c.seek(TP, position);
        return c;
    }

    static ConsumerRecord<String, String> record(long offset) {
        return new ConsumerRecord<>(TP.topic(), TP.partition(), offset, "k", "evento " + offset);
    }

    @Test
    void leeHastaElFinalAunqueLleguePorPartes() {
        MockConsumer<String, String> c = consumerAt(2, 5);
        c.schedulePollTask(() -> { }); // el primer poll no trae nada (como uno de 100 ms que no llega a tiempo)
        c.schedulePollTask(() -> c.addRecord(record(2)));
        c.schedulePollTask(() -> {
            c.addRecord(record(3));
            c.addRecord(record(4));
        });
        List<String> seen = new ArrayList<>();

        int n = TopicReader.catchUp(c, r -> seen.add(r.value()));

        assertEquals(3, n);
        assertEquals(List.of("evento 2", "evento 3", "evento 4"), seen);
        assertEquals(5, c.position(TP));
    }

    @Test
    void sinNadaPendienteNoEspera() {
        MockConsumer<String, String> c = consumerAt(5, 5);

        long start = System.nanoTime();
        int n = TopicReader.catchUp(c, r -> { });

        assertEquals(0, n);
        assertEquals(true, Duration.ofNanos(System.nanoTime() - start).toMillis() < 500, "no hace ningún poll");
    }
}
