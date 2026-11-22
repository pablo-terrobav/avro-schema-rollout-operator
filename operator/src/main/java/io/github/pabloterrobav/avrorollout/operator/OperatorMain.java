package io.github.pabloterrobav.avrorollout.operator;

import io.javaoperatorsdk.operator.Operator;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/**
 * El operador ({@code avro-rollout operator}, docs/diario/08 §4.7): un modo más del mismo jar y de la misma imagen. Vigila los cuatro
 * recursos en todos los namespaces.
 *
 * <ul>
 *   <li>{@code CONTRACTS_DIR}: los contratos de los topics de plataforma (por defecto {@code /app/contract}, el de la
 *       imagen).</li>
 *   <li>{@code WORK_DIR}: donde deja los certificados que lee de los {@code Secret} (por defecto
 *       {@code /tmp/avro-rollout-operator}).</li>
 * </ul>
 */
public final class OperatorMain {

    /** Los CRD que genera el build (target/classes/META-INF/fabric8). */
    static final List<String> CRDS = List.of("schemagovernances", "schemarollouts", "schemarolloutacks",
            "schemarolloutwaivers");

    private OperatorMain() {
    }

    public static void run() {
        Path contracts = Path.of(env("CONTRACTS_DIR", "/app/contract"));
        Governances governances = new Governances(Path.of(env("WORK_DIR", "/tmp/avro-rollout-operator")));
        Operator operator = new Operator();
        operator.register(new GovernanceReconciler(contracts));
        operator.register(new RolloutReconciler(governances));
        operator.register(new AckReconciler(governances));
        operator.register(new WaiverReconciler(governances));
        operator.installShutdownHook(Duration.ofSeconds(10));
        operator.start();
        System.out.println("[operator] en vivo: SchemaGovernance, SchemaRollout, SchemaRolloutAck, SchemaRolloutWaiver");
    }

    /** Imprime los cuatro CRD (para {@code kubectl apply -f -}): salen del jar, generados desde las clases. */
    public static void printCrds() throws IOException {
        for (String plural : CRDS) {
            String path = "/META-INF/fabric8/" + plural + ".avrorollout.pablo-terrobav.github.io-v1.yml";
            try (InputStream in = OperatorMain.class.getResourceAsStream(path)) {
                if (in == null) {
                    throw new IOException("no está " + path + " en el jar (¿se generaron los CRD en el build?)");
                }
                System.out.println("---");
                System.out.print(new String(in.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }
}
