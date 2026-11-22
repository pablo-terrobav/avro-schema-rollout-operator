package io.github.pabloterrobav.avrorollout.lineage;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Foto de metadata de Kafka en un instante, ya reducida a datos puros (sin AdminClient): lo que hace falta para
 * inferir lineage. La construye {@code io.github.pabloterrobav.avrorollout.runtime.lineage.LineageProcess}; los tests la fabrican a mano.
 *
 * @param topics    todos los topics del cluster
 * @param groups    consumer groups (miembros activos y offsets confirmados)
 * @param acls      ACLs ALLOW de escritura (WRITE o ALL) sobre topics
 * @param producers productores activos por topic ({@code describeProducers}); vacío si está desactivado
 */
public record Snapshot(Set<String> topics, List<Group> groups, List<Acl> acls, Map<String, List<Producer>> producers) {

    /** @param assigned topics con partitions asignadas a miembros vivos; @param committed topics con offsets confirmados */
    public record Group(String groupId, String state, Set<String> assigned, Set<String> committed) {
    }

    /** @param prefix true si el recurso es un prefijo (o {@code "*"}); false si es literal */
    public record Acl(String principal, String resource, boolean prefix) {
    }

    public record Producer(long producerId, int epoch, long lastTimestamp) {
    }
}
