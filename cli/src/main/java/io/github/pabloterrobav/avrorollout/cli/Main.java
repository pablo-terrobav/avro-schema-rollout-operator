package io.github.pabloterrobav.avrorollout.cli;

import java.nio.file.Path;
import java.util.List;
import io.github.pabloterrobav.avrorollout.check.EventMatcher;
import io.github.pabloterrobav.avrorollout.runtime.FactsReader;
import io.github.pabloterrobav.avrorollout.runtime.Loop;
import io.github.pabloterrobav.avrorollout.runtime.ProcessConfig;
import io.github.pabloterrobav.avrorollout.runtime.Readiness;
import io.github.pabloterrobav.avrorollout.runtime.assessor.AssessorProcess;
import io.github.pabloterrobav.avrorollout.runtime.check.AwaitProcess;
import io.github.pabloterrobav.avrorollout.runtime.coordinator.CoordinatorProcess;
import io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess;
import io.github.pabloterrobav.avrorollout.runtime.notifier.NotifierProcess;
import io.github.pabloterrobav.avrorollout.runtime.setup.SetupProcess;
import io.github.pabloterrobav.avrorollout.runtime.topics.TopicsProcess;
import io.github.pabloterrobav.avrorollout.runtime.watcher.WatcherProcess;
import io.github.pabloterrobav.avrorollout.watcher.Checkpoint;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/**
 * Watcher v0 de {@code _schemas}.
 *
 * <pre>
 * java -jar avro-schema-rollout.jar run  &lt;watcher.properties&gt;   # observa y publica hechos
 * java -jar avro-schema-rollout.jar dump &lt;watcher.properties&gt;   # imprime el topic de hechos y termina
 * java -jar avro-schema-rollout.jar replay &lt;watcher.properties&gt; # simula un arranque en frío: imprime, no publica
 * java -jar avro-schema-rollout.jar classify &lt;watcher.properties&gt; # clasifica cada versión con el texto de los hechos
 * </pre>
 */
public final class Main {


    private Main() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length >= 3 && args[0].equals("rollout")) {
            // rollout <config> <orden> [clave=valor ...]  (órdenes de personas al coordinador, docs/diario/05 §6m)
            CoordinatorProcess.rollout(ProcessConfig.load(Path.of(args[1])), args[2],
                    java.util.Arrays.copyOfRange(args, 3, args.length));
            return;
        }
        if (args.length >= 3 && args[0].equals("await")) {
            // await <config> <qué> [clave=valor ...]  (comprobaciones de las demostraciones; sale con 0 o 1)
            boolean ok = AwaitProcess.run(ProcessConfig.load(Path.of(args[1])), args[2],
                    EventMatcher.parse(List.of(args).subList(3, args.length)));
            System.exit(ok ? 0 : 1);
        }
        if (args.length == 1 && args[0].equals("operator")) {
            // operator: el operador de Kubernetes (fase 4b); dentro del cluster, con su ServiceAccount
            io.github.pabloterrobav.avrorollout.operator.OperatorMain.run();
            return;
        }
        if (args.length == 1 && args[0].equals("crds")) {
            // crds: los cuatro CRD generados desde las clases, para kubectl apply -f -
            io.github.pabloterrobav.avrorollout.operator.OperatorMain.printCrds();
            return;
        }
        if (args.length == 3 && args[0].equals("setup")) {
            // setup <config> <dir de contratos>  (topics de plataforma y contratos; idempotente)
            SetupProcess.run(ProcessConfig.load(Path.of(args[1])), Path.of(args[2]));
            return;
        }
        if (args.length != 2 || !List.of("run", "dump", "replay", "classify", "assess", "assess-live", "coordinate", "coordinate-live", "notify", "notify-live", "lineage", "lineage-live", "lineage-graph", "topics", "topics-live", "topics-list")
                .contains(args[0])) {
            System.err.println("Uso: avro-rollout (run|dump|replay|classify|assess|assess-live|coordinate|coordinate-live|notify|notify-live|lineage|lineage-live|lineage-graph|topics|topics-live|topics-list) <watcher.properties>");
            System.err.println("     avro-rollout rollout <coordinator.properties> <orden> [clave=valor ...]");
            System.err.println("     avro-rollout await <watcher.properties> (rollout|<familia>) [clave=valor ...] [timeout=s] [count=n]");
            System.err.println("     avro-rollout setup <watcher.properties> <dir de contratos>");
            System.err.println("     avro-rollout operator        # el operador de Kubernetes (fase 4b)");
            System.err.println("     avro-rollout crds            # imprime los CRD del operador");
            System.exit(2);
        }
        ProcessConfig cfg = ProcessConfig.load(Path.of(args[1]));
        if (args[0].equals("run") || args[0].endsWith("-live")) {
            // Los seis procesos de larga duración (no las órdenes ni las comprobaciones, que se lanzan con exec en el
            // mismo contenedor): el fichero de «en vivo» de un arranque anterior no vale (docs/diario/08 §7.9)
            Readiness.starting();
        }
        switch (args[0]) {
            case "dump" -> dump(cfg);
            case "replay" -> replay(cfg);
            case "classify" -> ClassifyCommand.run(cfg);
            case "assess" -> AssessorProcess.run(cfg);
            case "assess-live" -> AssessorProcess.live(cfg);
            case "coordinate" -> CoordinatorProcess.coordinate(cfg);
            case "notify" -> NotifierProcess.run(cfg);
            case "lineage" -> LineageProcess.run(cfg);
            case "lineage-live" -> Loop.every("lineage", cfg.settings(), () -> LineageProcess.run(cfg));
            case "lineage-graph" -> LineageProcess.graph(cfg);
            case "topics" -> TopicsProcess.run(cfg);
            case "topics-live" -> Loop.every("topics", cfg.settings(), () -> TopicsProcess.run(cfg));
            case "topics-list" -> TopicsProcess.list(cfg);
            case "coordinate-live" -> Loop.every("coordinador", cfg.settings(), () -> CoordinatorProcess.coordinate(cfg));
            case "notify-live" -> Loop.every("notificador", cfg.settings(), () -> NotifierProcess.run(cfg));
            default -> WatcherProcess.run(cfg);
        }
    }

    private static void dump(ProcessConfig cfg) {
        int n = FactsReader.readAll(cfg, r -> {
            SchemaFact f = r.value();
            System.out.printf("p%d@%d | %s | %s | %s%n  %s%n", r.partition(), r.offset(), r.key(),
                    f.getHeader().getEventType(), f.getHeader().getSourcePosition(), slots(f));
        });
        System.out.printf("%d hechos en %s%n", n, cfg.factsTopic());
    }

    private static String slots(SchemaFact f) {
        Object slot = f.getSourceGap() != null ? f.getSourceGap()
                : f.getStateObserved() != null ? f.getStateObserved()
                : f.getVersionRegistered() != null ? withoutSchema(f)
                : f.getVersionSoftDeleted() != null ? f.getVersionSoftDeleted()
                : f.getVersionHardDeleted() != null ? f.getVersionHardDeleted()
                : f.getCompatibilityChanged() != null ? f.getCompatibilityChanged()
                : f.getModeChanged() != null ? f.getModeChanged()
                : f.getSubjectDeleted();
        return "subject=" + f.getSubjectName() + " " + slot + " eventId=" + f.getHeader().getEventId();
    }

    private static String withoutSchema(SchemaFact f) {
        var v = f.getVersionRegistered();
        return "{version=%d, schemaId=%d, previousVersion=%s, fingerprint=%s, contentFingerprint=%s, schemaText=%s}"
                .formatted(v.getVersion(), v.getSchemaId(), v.getPreviousVersion(), v.getFingerprint(),
                        v.getContentFingerprint(), v.getSchemaText() == null ? "ausente" : "presente");
    }

    /** Lo que publicaría un Watcher sin checkpoint sobre el {@code _schemas} actual (no escribe nada). */
    private static void replay(ProcessConfig cfg) {
        int[] n = {0};
        WatcherProcess.loop(cfg, Checkpoint.COLD, true, kf -> {
            n[0]++;
            System.out.printf("%s | %s | %s%n  %s%n", kf.fact().getHeader().getSourcePosition(), kf.key(),
                    kf.fact().getHeader().getEventType(), slots(kf.fact()));
        });
        System.out.printf("%d hechos%n", n[0]);
    }
}
