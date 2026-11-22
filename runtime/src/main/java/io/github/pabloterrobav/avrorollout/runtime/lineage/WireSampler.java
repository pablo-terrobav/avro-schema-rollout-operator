package io.github.pabloterrobav.avrorollout.runtime.lineage;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.TopicSample;
import io.github.pabloterrobav.avrorollout.lineage.WireProjection.VersionRef;
import io.github.pabloterrobav.avrorollout.runtime.Clients;
import io.github.pabloterrobav.avrorollout.runtime.FactsReader;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/**
 * E/S del sampler del wire (docs/diario/01 §2.3): lee con {@code assign()} (sin group, sin commits) los últimos K registros
 * de cada partición de los tenant topics y extrae el schema id del formato Confluent ({@code 0x00} + id de 4 bytes).
 * Si la partición cabe entera en K, la lectura es <em>exhaustiva</em> y permite afirmar que un id ya no está.
 * Necesita permiso de lectura sobre los tenant topics (el mismo que {@code describeProducers}).
 */
final class WireSampler {

    static final int DEFAULT_K = 200;

    private WireSampler() {
    }

    static int k(ProcessConfig cfg) {
        return cfg.settings().integer("wire.sampleSize", DEFAULT_K);
    }

    /** Schema id del valor en formato Confluent, o -1 si no lo es. */
    static int schemaId(byte[] value) {
        if (value == null || value.length < 5 || value[0] != 0) {
            return -1;
        }
        return ByteBuffer.wrap(value, 1, 4).getInt();
    }

    static Map<String, TopicSample> sample(ProcessConfig cfg, Set<String> topics) {
        Map<String, TopicSample> out = new HashMap<>();
        List<String> tenantTopics = topics.stream().filter(t -> TopicNames.parse(cfg.cluster(), t).isPresent()).sorted().toList();
        if (tenantTopics.isEmpty()) {
            return out;
        }
        int k = k(cfg);
        try (var consumer = Clients.wireConsumer(cfg)) {
            for (String topic : tenantTopics) {
                var infos = consumer.partitionsFor(topic, Duration.ofSeconds(30));
                List<TopicPartition> tps = infos.stream().map(pi -> new TopicPartition(topic, pi.partition())).toList();
                var begin = consumer.beginningOffsets(tps);
                var end = consumer.endOffsets(tps);
                boolean exhaustive = true;
                consumer.assign(tps);
                for (TopicPartition tp : tps) {
                    long from = Math.max(begin.get(tp), end.get(tp) - k);
                    exhaustive &= from == begin.get(tp);
                    consumer.seek(tp, from);
                }
                Map<Integer, Long> first = new HashMap<>();
                int idle = 0;
                while (tps.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp)) && idle < 3) {
                    var records = consumer.poll(Duration.ofSeconds(2));
                    idle = records.isEmpty() ? idle + 1 : 0;
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        int id = schemaId(r.value());
                        if (id >= 0) {
                            first.merge(id, r.timestamp(), Math::min);
                        }
                    }
                }
                out.put(topic, new TopicSample(first, exhaustive));
            }
        }
        return out;
    }

    /** subject → (schema id → versión), de los hechos de schemafacts. Los ids no son únicos entre subjects. */
    static Map<String, Map<Integer, VersionRef>> idIndex(ProcessConfig cfg) {
        Map<String, Map<Integer, VersionRef>> out = new HashMap<>();
        FactsReader.readAll(cfg, r -> {
            var f = r.value();
            if (f == null || f.getSubjectName() == null) {
                return;
            }
            if (f.getVersionRegistered() != null) {
                var v = f.getVersionRegistered();
                String fp = v.getContentFingerprint() != null ? v.getContentFingerprint() : v.getFingerprint();
                out.computeIfAbsent(f.getSubjectName(), x -> new HashMap<>())
                        .put(v.getSchemaId(), new VersionRef(v.getVersion(), fp));
            } else if (f.getStateObserved() != null) {
                // C-6: tras un arranque en frío, las versiones que ya existían solo están en la foto
                for (var v : f.getStateObserved().getVersions()) {
                    String fp = v.getContentFingerprint() != null ? v.getContentFingerprint() : v.getFingerprint();
                    out.computeIfAbsent(f.getSubjectName(), x -> new HashMap<>())
                            .put(v.getSchemaId(), new VersionRef(v.getVersion(), fp));
                }
            }
        });
        return out;
    }

    static List<String> describe(Map<String, TopicSample> s) {
        List<String> out = new ArrayList<>();
        s.forEach((t, x) -> out.add(t + " ids=" + x.firstTimestamp().keySet() + (x.exhaustive() ? " (exhaustivo)" : " (parcial)")));
        return out;
    }
}
