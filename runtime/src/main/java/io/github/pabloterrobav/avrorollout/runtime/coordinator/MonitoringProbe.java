package io.github.pabloterrobav.avrorollout.runtime.coordinator;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import io.github.pabloterrobav.avrorollout.common.TopicNames;
import io.github.pabloterrobav.avrorollout.lineage.LineageProjection;
import io.github.pabloterrobav.avrorollout.rollout.GroupHealth;
import io.github.pabloterrobav.avrorollout.rollout.RolloutEngine;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

/**
 * E/S de la monitorización tras liberar (docs/diario/03 §7): para cada rollout RELEASED mide el lag de los participantes que
 * son consumer groups conocidos por el lineage ({@code endOffset - offset confirmado} en los topics del subject) y si
 * su group sigue vinculado. Solo metadata (Describe sobre groups y topics, sin leer datos). Los errores de consumo no
 * son observables con metadata nativa.
 */
final class MonitoringProbe {

    private MonitoringProbe() {
    }

    static Map<String, Map<String, GroupHealth>> measure(ProcessConfig cfg, RolloutEngine engine) {
        var released = engine.all().stream().filter(s -> s.status() == RolloutState.Status.RELEASED).toList();
        Map<String, Map<String, GroupHealth>> out = new HashMap<>();
        if (released.isEmpty()) {
            return out;
        }
        LineageProjection lineage = LineageProcess.projectionOf(cfg);
        try (Admin admin = Admin.create(cfg.kafka())) {
            for (var s : released) {
                Set<String> known = lineage.knownGroups(s.subjectName());
                Set<String> attached = lineage.attachedGroups(s.subjectName());
                Map<String, GroupHealth> health = new HashMap<>();
                for (String who : s.participants().keySet()) {
                    if (!known.contains(who)) {
                        continue; // no es un group conocido: sin dato
                    }
                    health.put(who, new GroupHealth(attached.contains(who) ? lag(admin, cfg, who, s.subjectName()) : 0,
                            attached.contains(who)));
                }
                out.put(s.rolloutId(), health);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("No se pudo medir el lag: " + e.getCause(), e.getCause());
        }
        return out;
    }

    private static long lag(Admin admin, ProcessConfig cfg, String group, String subject)
            throws ExecutionException, InterruptedException {
        var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        committed.keySet().forEach(tp -> {
            if (TopicNames.parse(cfg.cluster(), tp.topic()).map(p -> p.subjectName().equals(subject)).orElse(false)) {
                latest.put(tp, OffsetSpec.latest());
            }
        });
        if (latest.isEmpty()) {
            return 0;
        }
        var ends = admin.listOffsets(latest).all().get();
        long lag = 0;
        for (var tp : latest.keySet()) {
            lag += Math.max(0, ends.get(tp).offset() - committed.get(tp).offset());
        }
        return lag;
    }
}
