package io.github.pabloterrobav.avrorollout.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * El historial de los contratos ({@code history/}, docs/guia/04): una copia de cada versión registrada. Los contratos se
 * gobiernan en {@code FORWARD_TRANSITIVE}, así que el actual ({@code avro/<familia>.avsc}) debe poder leerse con
 * <b>cada</b> versión anterior (un lector viejo, datos nuevos). Y la última copia debe ser el contrato actual: si no,
 * falta guardarla. Lo comprueba aquí, sin Schema Registry, lo mismo que exigiría el SR al registrar.
 */
class ContractHistoryTest {

    private static final Path AVRO = Path.of("avro");
    private static final Path HISTORY = Path.of("history");
    private static final Pattern COPY = Pattern.compile("(.+)\\.v1-value\\.(\\d+)\\.avsc");

    private record Copy(Path path, int version) {
    }

    @TestFactory
    Stream<DynamicTest> cadaContratoTieneSuHistorialYEsCompatibleConTodo() throws IOException {
        List<Path> contracts;
        try (Stream<Path> s = Files.list(AVRO)) {
            contracts = s.filter(p -> p.toString().endsWith(".avsc")).sorted().toList();
        }
        assertFalse(contracts.isEmpty(), "no hay contratos en " + AVRO.toAbsolutePath());
        return contracts.stream().map(c -> DynamicTest.dynamicTest(family(c), () -> check(c)));
    }

    private static void check(Path contract) throws IOException {
        String family = family(contract);
        List<Copy> copies = copies(family);
        if (copies.isEmpty()) {
            fail(family + ": sin copia en history/ (" + family + ".v1-value.1.avsc)");
        }
        for (int i = 0; i < copies.size(); i++) {
            assertEquals(i + 1, copies.get(i).version(), family + ": falta la versión " + (i + 1) + " en history/");
        }
        String current = Files.readString(contract);
        Copy last = copies.get(copies.size() - 1);
        if (!current.equals(Files.readString(last.path()))) {
            fail(family + ": el contrato actual no es la última copia (" + last.path().getFileName()
                    + "); guarda la nueva como " + family + ".v1-value." + (last.version() + 1) + ".avsc");
        }

        Schema writer = new Schema.Parser().parse(current);
        List<String> problems = new ArrayList<>();
        for (Copy c : copies) {
            Schema reader = new Schema.Parser().parse(c.path().toFile());
            var result = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer).getResult();
            if (result.getCompatibility() != SchemaCompatibilityType.COMPATIBLE) {
                result.getIncompatibilities().forEach(x -> problems.add("v" + c.version() + ": " + x.getType() + " en "
                        + x.getLocation() + " (" + x.getMessage() + ")"));
            }
        }
        assertEquals(List.of(), problems, family + ": un lector con una versión anterior no puede leer el actual");
    }

    private static List<Copy> copies(String family) throws IOException {
        try (Stream<Path> s = Files.list(HISTORY)) {
            return s.map(p -> {
                Matcher m = COPY.matcher(p.getFileName().toString());
                return m.matches() && m.group(1).equals(family) ? new Copy(p, Integer.parseInt(m.group(2))) : null;
            }).filter(c -> c != null).sorted(Comparator.comparingInt(Copy::version)).toList();
        }
    }

    private static String family(Path contract) {
        String name = contract.getFileName().toString();
        return name.substring(0, name.length() - ".avsc".length());
    }
}
