package io.github.pabloterrobav.avrorollout.runtime;

import java.util.Properties;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;
import platform.schemaecosystem.v1.notifications.NotificationEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.topicfacts.TopicFact;

/**
 * Fábrica de clientes Kafka de todos los procesos. Ninguno usa consumer group (D-41). Los client id se mantienen: cada
 * proceso se reconoce por ellos en el broker.
 */
public final class Clients {

    private Clients() {
    }

    /** Lector crudo de {@code _schemas}: clave y valor son JSON en texto. */
    public static KafkaConsumer<String, String> schemasConsumer(ProcessConfig cfg) {
        Properties p = baseConsumer(cfg, "avro-watcher-" + cfg.cluster());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return new KafkaConsumer<>(p);
    }

    /** Lector de bytes crudos de los tenant topics (sampler del wire): sin deserializar el valor. */
    public static KafkaConsumer<byte[], byte[]> wireConsumer(ProcessConfig cfg) {
        Properties p = baseConsumer(cfg, "avro-lineage-" + cfg.cluster() + "-wire");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return new KafkaConsumer<>(p);
    }

    /** Lector del topic de hechos con las clases generadas del contrato. */
    public static KafkaConsumer<String, SchemaFact> factsConsumer(ProcessConfig cfg) {
        return avroConsumer(cfg, "avro-watcher-" + cfg.cluster());
    }

    /** Productor de hechos del Watcher. */
    public static KafkaProducer<String, SchemaFact> factsProducer(ProcessConfig cfg) {
        return avroProducer(cfg, "avro-watcher-" + cfg.cluster());
    }

    /** Lector del topic de evaluaciones. */
    public static KafkaConsumer<String, SchemaAssessment> assessmentsConsumer(ProcessConfig cfg) {
        return avroConsumer(cfg, "avro-assessor-" + cfg.cluster() + "-reader");
    }

    /** Productor de evaluaciones. */
    public static KafkaProducer<String, SchemaAssessment> assessmentsProducer(ProcessConfig cfg) {
        return avroProducer(cfg, "avro-assessor-" + cfg.cluster());
    }

    /** Lector de eventos de rollout (el estado de un rollout es el fold de estos eventos). */
    public static KafkaConsumer<String, RolloutEvent> rolloutConsumer(ProcessConfig cfg) {
        return avroConsumer(cfg, "avro-coordinator-" + cfg.cluster() + "-reader");
    }

    /** Productor de eventos de rollout. */
    public static KafkaProducer<String, RolloutEvent> rolloutProducer(ProcessConfig cfg) {
        return avroProducer(cfg, "avro-coordinator-" + cfg.cluster());
    }

    /** Lector de notificaciones (lo ya pedido, redactado y entregado). */
    public static KafkaConsumer<String, NotificationEvent> notificationConsumer(ProcessConfig cfg) {
        return avroConsumer(cfg, "avro-notifier-" + cfg.cluster() + "-reader");
    }

    /** Productor de notificaciones. */
    public static KafkaProducer<String, NotificationEvent> notificationProducer(ProcessConfig cfg) {
        return avroProducer(cfg, "avro-notifier-" + cfg.cluster());
    }

    /** Lector de hechos de lineage (el grafo es el fold de estos hechos). */
    public static KafkaConsumer<String, LineageFact> lineageConsumer(ProcessConfig cfg) {
        return avroConsumer(cfg, "avro-lineage-" + cfg.cluster() + "-reader");
    }

    /** Productor de hechos de lineage. */
    public static KafkaProducer<String, LineageFact> lineageProducer(ProcessConfig cfg) {
        return avroProducer(cfg, "avro-lineage-" + cfg.cluster());
    }

    /** Lector de hechos de topics. */
    public static KafkaConsumer<String, TopicFact> topicConsumer(ProcessConfig cfg) {
        return avroConsumer(cfg, "avro-topics-" + cfg.cluster() + "-reader");
    }

    /** Productor de hechos de topics. */
    public static KafkaProducer<String, TopicFact> topicProducer(ProcessConfig cfg) {
        return avroProducer(cfg, "avro-topics-" + cfg.cluster());
    }

    /** Lector Avro con las clases generadas del contrato. */
    public static <V> KafkaConsumer<String, V> avroConsumer(ProcessConfig cfg, String clientId) {
        Properties p = baseConsumer(cfg, clientId);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        p.put("schema.registry.url", cfg.schemaRegistryUrl());
        p.put("specific.avro.reader", "true");
        return new KafkaConsumer<>(p);
    }

    /**
     * Productor Avro. El contrato lo registra el pipeline, no el proceso (D-42): {@code auto.register.schemas=false};
     * {@code avro.remove.java.properties=true} quita las propiedades {@code avro.java.string} que añaden las clases
     * generadas, para que el esquema coincida con el registrado al buscar su id.
     */
    public static <V> KafkaProducer<String, V> avroProducer(ProcessConfig cfg, String clientId) {
        Properties p = cfg.kafka();
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        p.put("schema.registry.url", cfg.schemaRegistryUrl());
        p.put("auto.register.schemas", "false");
        p.put("use.latest.version", "false");
        p.put("avro.remove.java.properties", "true");
        return new KafkaProducer<>(p);
    }

    private static Properties baseConsumer(ProcessConfig cfg, String clientId) {
        Properties p = cfg.kafka();
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        return p;
    }
}
