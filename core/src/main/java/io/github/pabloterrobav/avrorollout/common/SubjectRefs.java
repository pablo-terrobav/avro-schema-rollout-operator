package io.github.pabloterrobav.avrorollout.common;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import platform.schemaecosystem.v1.schemafacts.SubjectRef;

/**
 * Interpreta la nomenclatura del caso de partida {@code <cluster>.<domain>.<subject>.<version>-value}
 * y calcula la clave Kafka de cada hecho (docs/diario/04, §3).
 */
public final class SubjectRefs {

    private static final Pattern NAMING =
            Pattern.compile("^([a-z0-9]+)\\.([^.]+)\\.([^.]+)\\.(v\\d+)-value$");

    private SubjectRefs() {
    }

    /** SubjectRef de un subject; si no sigue la nomenclatura (o es de otro cluster) solo lleva el cluster. */
    public static SubjectRef of(String cluster, String subjectName) {
        SubjectRef.Builder ref = SubjectRef.newBuilder().setCluster(cluster);
        if (subjectName != null) {
            Matcher m = NAMING.matcher(subjectName);
            if (m.matches() && m.group(1).equals(cluster)) {
                ref.setDomain(m.group(2)).setSubject(m.group(3)).setMajorVersion(m.group(4));
            }
        }
        return ref.build();
    }

    /**
     * Clave Kafka: todo lo que ocurre sobre un mismo contrato cae en la misma partición.
     * <ul>
     *   <li>conforme: {@code bss/customers/accountcreated/v1}</li>
     *   <li>no conforme: {@code bss/_raw/<subjectName>}</li>
     *   <li>global: {@code bss/_global}</li>
     * </ul>
     */
    public static String key(SubjectRef ref, String subjectName) {
        if (ref.getDomain() != null) {
            return String.join("/", ref.getCluster(), ref.getDomain(), ref.getSubject(), ref.getMajorVersion());
        }
        return subjectName == null ? ref.getCluster() + "/_global" : ref.getCluster() + "/_raw/" + subjectName;
    }
}
