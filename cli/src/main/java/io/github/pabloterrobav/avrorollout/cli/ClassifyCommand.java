package io.github.pabloterrobav.avrorollout.cli;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.common.Classification;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.runtime.FactsReader;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/**
 * Modo {@code classify} (solo lectura): lee el topic de hechos de un cluster y clasifica cada versión
 * usando <b>únicamente</b> el texto de esquema que viaja en los hechos (contrato v4, D-75), sin
 * consultar el Schema Registry. Prueba de extremo a extremo de que los hechos son autosuficientes y
 * embrión del motor de evaluación (docs/diario/05 §6i).
 */
final class ClassifyCommand {

    private record Entry(int schemaId, Schema schema, boolean deleted) {
    }

    private ClassifyCommand() {
    }

    static void run(ProcessConfig cfg) {
        Map<String, TreeMap<Integer, Entry>> state = new HashMap<>();
        int[] counts = {0, 0};
        FactsReader.readAll(cfg, r -> {
            SchemaFact f = r.value();
            if (f == null || f.getSubjectName() == null) {
                return;
            }
            TreeMap<Integer, Entry> versions = state.computeIfAbsent(f.getSubjectName(), s -> new TreeMap<>());
            switch (f.getHeader().getEventType()) {
                case VERSION_REGISTERED -> {
                    var v = f.getVersionRegistered();
                    Schema schema = parse(v.getSchemaText());
                    if (schema == null) {
                        System.out.printf("%-48s v%d  sin texto de esquema en el hecho (anterior a la v4)%n",
                                f.getSubjectName(), v.getVersion());
                        counts[1]++;
                    } else {
                        print(f.getSubjectName(), v.getVersion(), schema, versions, "registrada");
                        counts[0]++;
                    }
                    versions.put(v.getVersion(), new Entry(v.getSchemaId(), schema, false));
                }
                case VERSION_SOFT_DELETED -> {
                    Entry e = versions.get(f.getVersionSoftDeleted().getVersion());
                    if (e != null) {
                        versions.put(f.getVersionSoftDeleted().getVersion(), new Entry(e.schemaId(), e.schema(), true));
                    }
                }
                case VERSION_HARD_DELETED -> versions.remove(f.getVersionHardDeleted().getVersion());
                case SUBJECT_DELETED -> {
                    var d = f.getSubjectDeleted();
                    var affected = d.getUpToVersion() == null ? versions : versions.headMap(d.getUpToVersion(), true);
                    affected.replaceAll((ver, e) -> new Entry(e.schemaId(), e.schema(), true));
                }
                case STATE_OBSERVED -> {
                    versions.clear();
                    for (var o : f.getStateObserved().getVersions()) {
                        Schema schema = parse(o.getSchemaText());
                        if (schema != null) {
                            print(f.getSubjectName(), o.getVersion(), schema, versions, "foto");
                            counts[0]++;
                        } else {
                            counts[1]++;
                        }
                        versions.put(o.getVersion(), new Entry(o.getSchemaId(), schema, o.getDeleted()));
                    }
                }
                default -> { }
            }
        });
        System.out.printf("%d versiones clasificadas desde los hechos, %d sin texto de esquema%n", counts[0], counts[1]);
    }

    private static void print(String subject, int version, Schema schema, TreeMap<Integer, Entry> before, String origin) {
        Existing prev = null;
        List<Existing> live = new ArrayList<>();
        List<Existing> everything = new ArrayList<>();
        for (var e : before.headMap(version).entrySet()) {
            if (e.getValue().schema() == null) {
                continue;
            }
            Existing x = new Existing(e.getKey(), e.getValue().schema());
            prev = x;
            everything.add(x);
            if (!e.getValue().deleted()) {
                live.add(x);
            }
        }
        Classification vsPrev = CompatibilityClassifier.classify(schema, prev == null ? List.of() : List.of(prev));
        Classification vsLive = CompatibilityClassifier.classify(schema, live);
        Classification vsAll = CompatibilityClassifier.classify(schema, everything);
        System.out.printf("%-48s v%d  [%s] vs anterior: %-13s vs vivas: %-13s vs todas: %s%n", subject, version, origin,
                vsPrev.changeClass(), vsLive.changeClass(), vsAll.changeClass());
        if (vsLive.changeClass() != vsAll.changeClass()) {
            System.out.println("    ^ difieren porque hay versiones borradas (soft delete) fuera de 'vivas'");
        }
        List<String> reasons = new ArrayList<>(vsAll.backward().reasons());
        reasons.addAll(vsAll.forward().reasons());
        reasons.stream().limit(2).forEach(x -> System.out.println("    - " + x));
    }

    private static Schema parse(String text) {
        if (text == null) {
            return null;
        }
        try {
            return new Schema.Parser().parse(text);
        } catch (SchemaParseException e) {
            return null; // con referencias a otros subjects no se puede parsear aislado
        }
    }
}
