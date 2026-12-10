package io.github.pabloterrobav.avrorollout.assessor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import platform.schemaecosystem.v1.lineagefacts.LineageFact;

/**
 * El suelo del wire <b>en un instante</b> (docs/diario/08 §8.5 y §8.9): la versión más baja que tenía mensajes en los
 * tenant topics del subject en ese momento. La mitad de los datos de {@code vsInUse} lo pregunta en el instante en que
 * se registró la versión nueva, así que reprocesar el histórico da siempre lo mismo, se lean los hechos en el orden que
 * se lean.
 *
 * <p>Fold de los hechos {@code SCHEMA_ID_FIRST_SEEN} y {@code SCHEMA_ID_RETIRED} de lineagefacts. Cada schema id de cada
 * tenant tiene intervalos de presencia: desde {@code firstSeenAt} (el timestamp del mensaje más antiguo visto) hasta el
 * {@code occurredAt} de su retirada (cuando el sampler dejó de verlo). Un id puede volver a aparecer: otro intervalo.
 * Los ids sin versión (contratos ajenos) no cuentan.
 */
public final class WireTimeline {

    /** Interfaz que consulta el motor: así no depende de cómo se construye. */
    public interface Floors {
        /** @return la versión más baja con mensajes en {@code at}, o vacío si no hay datos del wire en ese instante */
        OptionalInt floorAt(String subjectName, Instant at);

        Floors NONE = (subject, at) -> OptionalInt.empty();
    }

    private static final class Presence {
        final int version;
        final Instant from;
        Instant to; // null = sigue

        Presence(int version, Instant from) {
            this.version = version;
            this.from = from;
        }
    }

    /** subject → ("tenant#id" → intervalos, en orden de llegada). */
    private final Map<String, Map<String, List<Presence>>> bySubject = new HashMap<>();

    public void apply(LineageFact f) {
        switch (f.getHeader().getEventType()) {
            case SCHEMA_ID_FIRST_SEEN -> {
                var a = f.getSchemaIdFirstSeen();
                if (a.getVersion() == null) {
                    return;
                }
                var list = presences(f.getSubjectName(), a.getTenant(), a.getSchemaId());
                if (list.isEmpty() || list.get(list.size() - 1).to != null) {
                    list.add(new Presence(a.getVersion(), a.getFirstSeenAt()));
                }
            }
            case SCHEMA_ID_RETIRED -> {
                var a = f.getSchemaIdRetired();
                var list = presences(f.getSubjectName(), a.getTenant(), a.getSchemaId());
                if (!list.isEmpty() && list.get(list.size() - 1).to == null) {
                    list.get(list.size() - 1).to = f.getHeader().getOccurredAt();
                }
            }
            default -> { }
        }
    }

    /** Como función: {@code timeline::floorAt}. */
    public OptionalInt floorAt(String subjectName, Instant at) {
        int min = Integer.MAX_VALUE;
        for (var list : bySubject.getOrDefault(subjectName, Map.of()).values()) {
            for (Presence p : list) {
                if (!p.from.isAfter(at) && (p.to == null || at.isBefore(p.to))) {
                    min = Math.min(min, p.version);
                }
            }
        }
        return min == Integer.MAX_VALUE ? OptionalInt.empty() : OptionalInt.of(min);
    }

    public Floors floors() {
        return this::floorAt;
    }

    private List<Presence> presences(String subject, String tenant, int schemaId) {
        return bySubject.computeIfAbsent(subject, s -> new HashMap<>())
                .computeIfAbsent(tenant + "#" + schemaId, k -> new ArrayList<>());
    }
}
