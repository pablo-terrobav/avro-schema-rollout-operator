package io.github.pabloterrobav.avrorollout.watcher;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.common.Fingerprints;
import io.github.pabloterrobav.avrorollout.common.SubjectRefs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import platform.schemaecosystem.v1.schemafacts.ConfigChanged;
import platform.schemaecosystem.v1.schemafacts.ConfigScope;
import platform.schemaecosystem.v1.schemafacts.EventHeader;
import platform.schemaecosystem.v1.schemafacts.EventSource;
import platform.schemaecosystem.v1.schemafacts.ObservedVersion;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;
import platform.schemaecosystem.v1.schemafacts.SchemaFactType;
import platform.schemaecosystem.v1.schemafacts.SourceGap;
import platform.schemaecosystem.v1.schemafacts.StateObserved;
import platform.schemaecosystem.v1.schemafacts.SubjectDeleted;
import platform.schemaecosystem.v1.schemafacts.SubjectRef;
import platform.schemaecosystem.v1.schemafacts.VersionRef;
import platform.schemaecosystem.v1.schemafacts.VersionRegistered;

/**
 * Proyección del estado de un Schema Registry reconstruida a partir de {@code _schemas},
 * y traducción de cada record a hechos {@code schemafacts}.
 *
 * <p>Reglas verificadas con records reales (docs/diario/05, Fase 1):
 * <ul>
 *   <li>{@code NOOP}: sincronización interna del SR; no produce hechos.</li>
 *   <li>{@code SCHEMA} con valor y {@code deleted=false}: versión registrada.</li>
 *   <li>{@code SCHEMA} con {@code deleted=true}: soft delete (el SR reescribe el record completo).</li>
 *   <li>{@code SCHEMA} tombstone: hard delete.</li>
 *   <li>{@code CONFIG}/{@code MODE}: con subject en la clave, del subject; sin subject, global.
 *       Valor null = se elimina el valor explícito.</li>
 *   <li>{@code DELETE_SUBJECT}: un único record para todas las versiones ≤ {@code version};
 *       el SR no reescribe los SCHEMA, así que se aplica aquí a cada versión.</li>
 *   <li>{@code CLEAR_SUBJECT}: borrado permanente del subject.</li>
 * </ul>
 * Solo se emiten <em>cambios</em>: un CONFIG que repite el valor vigente no produce hecho.
 *
 * <p>Las transiciones solo son fiables sobre records que el cleaner aún no ha compactado.
 * Para un arranque en frío, {@link #snapshot} da una foto del estado en lugar de transiciones
 * (docs/diario/05 §6d, escenario (d), D-48).
 *
 * <p>En un arranque en caliente el estado se siembra con {@link #seed} desde los hechos ya
 * publicados, no desde {@code _schemas}: con el topic compactado, los records anteriores al
 * checkpoint pueden haber desaparecido (H-01, D-59).
 */
public final class SchemasProjection {

    private static final Logger LOG = LoggerFactory.getLogger(SchemasProjection.class);
    private static final String GLOBAL = "\u0000global";

    private final String cluster;
    private final EventSource source;

    /** subject -> versión -> estado. TreeMap para conocer la versión anterior. */
    private final Map<String, TreeMap<Integer, VersionState>> versions = new HashMap<>();
    private final Map<String, String> compatibility = new HashMap<>();
    private final Map<String, String> mode = new HashMap<>();
    /** subject (o GLOBAL) -> timestamp del último record que lo afectó. Orden de inserción estable. */
    private final Map<String, Long> lastChange = new java.util.LinkedHashMap<>();

    private record VersionState(int schemaId, boolean deleted, String fingerprint,
                                String contentFingerprint, String schemaText) {
        VersionState asDeleted() {
            return new VersionState(schemaId, true, fingerprint, contentFingerprint, schemaText);
        }
    }

    /** Hecho listo para publicar, con su clave Kafka. */
    public record KeyedFact(String key, SchemaFact fact) {
    }

    public SchemasProjection(String cluster, String watcherVersion) {
        this.cluster = cluster;
        this.source = EventSource.newBuilder()
                .setComponent("avro-watcher").setInstance(cluster).setVersion(watcherVersion).build();
    }

    /** Aplica un record al estado y devuelve los hechos que genera (0 o 1). */
    public List<KeyedFact> apply(SchemasRecord r, Instant observedAt) {
        SchemaFact.Builder f = switch (r.keyType()) {
            case "NOOP" -> null;
            case "SCHEMA" -> onSchema(r);
            case "CONFIG" -> onConfig(r, compatibility, true);
            case "MODE" -> onConfig(r, mode, false);
            case "DELETE_SUBJECT" -> onDeleteSubject(r, false);
            case "CLEAR_SUBJECT" -> onDeleteSubject(r, true);
            default -> {
                LOG.warn("keytype desconocido '{}' en offset {}: se ignora", r.keyType(), r.offset());
                yield null;
            }
        };
        if (!"NOOP".equals(r.keyType())) {
            String scopeKey = r.subject() == null ? GLOBAL : r.subject();
            lastChange.remove(scopeKey);
            lastChange.put(scopeKey, r.timestamp());
        }
        if (f == null) {
            return List.of();
        }
        SchemaFactType type = typeOf(f);
        return List.of(finish(f, type, r.subject(), r.offset(), r.timestamp(), observedAt,
                cluster + "/_schemas/" + r.offset() + "/" + type));
    }

    /**
     * Aplica al estado un hecho ya publicado (arranque en caliente, D-59). Es la operación inversa
     * de {@link #apply}: tras sembrar con los hechos de un log, el estado es el mismo que tras
     * aplicar el log (lo comprueba {@code SeedFromFactsTest}).
     */
    public void seed(SchemaFact f) {
        String subject = f.getSubjectName();
        String scopeKey = subject == null ? GLOBAL : subject;
        TreeMap<Integer, VersionState> vs = versions.computeIfAbsent(scopeKey, s -> new TreeMap<>());
        switch (f.getHeader().getEventType()) {
            case VERSION_REGISTERED -> {
                var v = f.getVersionRegistered();
                vs.put(v.getVersion(), new VersionState(v.getSchemaId(), false, v.getFingerprint(),
                        v.getContentFingerprint(), v.getSchemaText()));
            }
            case VERSION_SOFT_DELETED -> {
                var v = f.getVersionSoftDeleted();
                VersionState known = vs.get(v.getVersion());
                int id = v.getSchemaId() != null ? v.getSchemaId() : known != null ? known.schemaId() : -1;
                vs.put(v.getVersion(), known == null
                        ? new VersionState(id, true, null, null, null) : known.asDeleted());
            }
            case VERSION_HARD_DELETED -> vs.remove(f.getVersionHardDeleted().getVersion());
            case COMPATIBILITY_CHANGED -> putOrRemove(compatibility, scopeKey, f.getCompatibilityChanged().getTo());
            case MODE_CHANGED -> putOrRemove(mode, scopeKey, f.getModeChanged().getTo());
            case SUBJECT_DELETED -> {
                var d = f.getSubjectDeleted();
                var affected = d.getUpToVersion() == null ? vs : vs.headMap(d.getUpToVersion(), true);
                if (d.getPermanent()) {
                    affected.clear();
                } else {
                    affected.replaceAll((ver, st) -> st.asDeleted());
                }
            }
            case STATE_OBSERVED -> {
                var st = f.getStateObserved();
                vs.clear();
                st.getVersions().forEach(o -> vs.put(o.getVersion(),
                        new VersionState(o.getSchemaId(), o.getDeleted(), o.getFingerprint(),
                                o.getContentFingerprint(), o.getSchemaText())));
                putOrRemove(compatibility, scopeKey, st.getCompatibility());
                putOrRemove(mode, scopeKey, st.getMode());
            }
            default -> {
                return; // SOURCE_GAP_DETECTED, UNKNOWN: no cambian el estado
            }
        }
        lastChange.remove(scopeKey);
        lastChange.put(scopeKey, f.getHeader().getOccurredAt().toEpochMilli());
    }

    private static void putOrRemove(Map<String, String> m, String k, String v) {
        if (v == null) {
            m.remove(k);
        } else {
            m.put(k, v);
        }
    }

    /**
     * Hecho de hueco (D-60): faltan los offsets [{@code first}, {@code last}] de {@code _schemas}.
     * Se publica con {@code sourcePosition} = {@code last}, justo antes del record que sigue al
     * hueco, para que el checkpoint por máximo siga siendo válido.
     */
    public KeyedFact gap(long first, long last, long occurredAtMs, Instant observedAt) {
        SchemaFact.Builder f = SchemaFact.newBuilder().setSourceGap(
                SourceGap.newBuilder().setFirstMissingOffset(first).setLastMissingOffset(last).build());
        return finish(f, SchemaFactType.SOURCE_GAP_DETECTED, null, last, occurredAtMs, observedAt,
                cluster + "/_schemas/" + first + "-" + last + "/SOURCE_GAP_DETECTED");
    }

    /**
     * Foto del estado actual: un {@code STATE_OBSERVED} por subject conocido y otro para la config
     * global, si la hay. Todos llevan {@code sourcePosition} = {@code atOffset} (el último offset
     * reconstruido), de modo que el checkpoint los cuenta como publicados hasta ahí.
     */
    public List<KeyedFact> snapshot(long atOffset, Instant observedAt) {
        List<KeyedFact> out = new ArrayList<>();
        for (Map.Entry<String, Long> e : lastChange.entrySet()) {
            String scopeKey = e.getKey();
            boolean global = GLOBAL.equals(scopeKey);
            String subject = global ? null : scopeKey;
            List<ObservedVersion> vs = new ArrayList<>();
            versions.getOrDefault(scopeKey, new TreeMap<>()).forEach((v, st) -> vs.add(ObservedVersion.newBuilder()
                    .setVersion(v).setSchemaId(st.schemaId()).setFingerprint(st.fingerprint())
                    .setDeleted(st.deleted()).setSchemaText(st.schemaText())
                    .setContentFingerprint(st.contentFingerprint()).build()));
            if (vs.isEmpty() && !compatibility.containsKey(scopeKey) && !mode.containsKey(scopeKey)) {
                continue; // nada que contar (p. ej. subject borrado de forma permanente)
            }
            SchemaFact.Builder f = SchemaFact.newBuilder().setStateObserved(StateObserved.newBuilder()
                    .setVersions(vs)
                    .setCompatibility(compatibility.get(scopeKey))
                    .setMode(mode.get(scopeKey))
                    .setScope(global ? ConfigScope.GLOBAL : ConfigScope.SUBJECT)
                    .build());
            String key = SubjectRefs.key(SubjectRefs.of(cluster, subject), subject);
            out.add(finish(f, SchemaFactType.STATE_OBSERVED, subject, atOffset, e.getValue(), observedAt,
                    cluster + "/_schemas/" + atOffset + "/STATE_OBSERVED/" + key));
        }
        return out;
    }

    private KeyedFact finish(SchemaFact.Builder f, SchemaFactType type, String subject, long offset,
                             long occurredAtMs, Instant observedAt, String idName) {
        SubjectRef ref = SubjectRefs.of(cluster, subject);
        f.setHeader(EventHeader.newBuilder()
                .setEventId(EventIds.v5(idName))
                .setEventType(type)
                .setOccurredAt(Instant.ofEpochMilli(occurredAtMs))
                .setObservedAt(observedAt)
                .setSource(source)
                .setSourcePosition("_schemas@" + cluster + ":" + offset)
                .build());
        f.setSubjectRef(ref).setSubjectName(subject);
        return new KeyedFact(SubjectRefs.key(ref, subject), f.build());
    }

    private SchemaFact.Builder onSchema(SchemasRecord r) {
        TreeMap<Integer, VersionState> subjectVersions = versions.computeIfAbsent(r.subject(), s -> new TreeMap<>());
        int version = r.version();
        VersionState known = subjectVersions.get(version);

        if (r.isTombstone()) {
            subjectVersions.remove(version);
            return SchemaFact.newBuilder().setVersionHardDeleted(VersionRef.newBuilder()
                    .setVersion(version).setSchemaId(known == null ? null : known.schemaId()).build());
        }

        JsonNode v = r.value();
        int schemaId = v.get("id").asInt();
        boolean deleted = v.path("deleted").asBoolean(false);
        String schemaText = v.get("schema").asText();
        Fingerprints.Canonical canonical = Fingerprints.of(schemaText);
        VersionState next = new VersionState(schemaId, deleted, canonical.fingerprint(),
                canonical.contentFingerprint(), schemaText);
        if (next.equals(known)) {
            return null; // sin cambio de estado
        }
        subjectVersions.put(version, next);

        if (deleted) {
            return SchemaFact.newBuilder().setVersionSoftDeleted(
                    VersionRef.newBuilder().setVersion(version).setSchemaId(schemaId).build());
        }
        Integer previous = subjectVersions.lowerKey(version);
        return SchemaFact.newBuilder().setVersionRegistered(VersionRegistered.newBuilder()
                .setVersion(version)
                .setSchemaId(schemaId)
                .setFingerprint(canonical.fingerprint())
                .setCanonicalSchema(canonical.canonicalSchema())
                .setSchemaText(schemaText)
                .setContentFingerprint(canonical.contentFingerprint())
                .setPreviousVersion(previous)
                .build());
    }

    private SchemaFact.Builder onConfig(SchemasRecord r, Map<String, String> state, boolean isCompatibility) {
        String scopeKey = r.subject() == null ? GLOBAL : r.subject();
        String field = isCompatibility ? "compatibilityLevel" : "mode";
        String to = r.isTombstone() || !r.value().hasNonNull(field) ? null : r.value().get(field).asText();
        String from = state.get(scopeKey);
        if (Objects.equals(from, to)) {
            return null;
        }
        if (to == null) {
            state.remove(scopeKey);
        } else {
            state.put(scopeKey, to);
        }
        ConfigChanged change = ConfigChanged.newBuilder()
                .setFrom(from).setTo(to)
                .setScope(r.subject() == null ? ConfigScope.GLOBAL : ConfigScope.SUBJECT)
                .build();
        return isCompatibility
                ? SchemaFact.newBuilder().setCompatibilityChanged(change)
                : SchemaFact.newBuilder().setModeChanged(change);
    }

    private SchemaFact.Builder onDeleteSubject(SchemasRecord r, boolean permanent) {
        Integer upTo = r.isTombstone() || !r.value().hasNonNull("version") ? null : r.value().get("version").asInt();
        TreeMap<Integer, VersionState> subjectVersions = versions.getOrDefault(r.subject(), new TreeMap<>());
        var affected = upTo == null ? subjectVersions : subjectVersions.headMap(upTo, true);
        if (permanent) {
            affected.clear();
        } else {
            affected.replaceAll((ver, st) -> st.asDeleted());
        }
        return SchemaFact.newBuilder().setSubjectDeleted(
                SubjectDeleted.newBuilder().setUpToVersion(upTo).setPermanent(permanent).build());
    }

    private static SchemaFactType typeOf(SchemaFact.Builder f) {
        if (f.hasVersionRegistered()) return SchemaFactType.VERSION_REGISTERED;
        if (f.hasVersionSoftDeleted()) return SchemaFactType.VERSION_SOFT_DELETED;
        if (f.hasVersionHardDeleted()) return SchemaFactType.VERSION_HARD_DELETED;
        if (f.hasCompatibilityChanged()) return SchemaFactType.COMPATIBILITY_CHANGED;
        if (f.hasModeChanged()) return SchemaFactType.MODE_CHANGED;
        if (f.hasSubjectDeleted()) return SchemaFactType.SUBJECT_DELETED;
        if (f.hasStateObserved()) return SchemaFactType.STATE_OBSERVED;
        if (f.hasSourceGap()) return SchemaFactType.SOURCE_GAP_DETECTED;
        return SchemaFactType.UNKNOWN;
    }
}
