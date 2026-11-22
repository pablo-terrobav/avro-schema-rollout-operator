package io.github.pabloterrobav.avrorollout.runtime;

import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/** Lee un topic de hechos completo (todas las particiones, de principio a fin) y termina. */
public final class FactsReader {

    private FactsReader() {
    }

    public static int readAll(ProcessConfig cfg, Consumer<ConsumerRecord<String, SchemaFact>> sink) {
        return TopicReader.readAll(Clients.factsConsumer(cfg), cfg.factsTopic(), sink);
    }
}
