package io.github.pabloterrobav.avrorollout.assessor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import io.github.pabloterrobav.avrorollout.common.Classification;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier;
import io.github.pabloterrobav.avrorollout.common.CompatibilityClassifier.Existing;
import io.github.pabloterrobav.avrorollout.common.EventIds;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import platform.schemaecosystem.v1.assessments.AssessmentType;
import platform.schemaecosystem.v1.assessments.ChangeClassification;
import platform.schemaecosystem.v1.assessments.Comparison;
import platform.schemaecosystem.v1.assessments.CompatWindowClosed;
import platform.schemaecosystem.v1.assessments.EventHeader;
import platform.schemaecosystem.v1.assessments.EventSource;
import platform.schemaecosystem.v1.assessments.InUseBasis;
import platform.schemaecosystem.v1.assessments.InUseComparison;
import platform.schemaecosystem.v1.assessments.InUseHalf;
import platform.schemaecosystem.v1.assessments.PolicyViolation;
import platform.schemaecosystem.v1.assessments.SchemaAssessment;
import platform.schemaecosystem.v1.assessments.SchemaChangeClassified;
import platform.schemaecosystem.v1.assessments.Severity;
import platform.schemaecosystem.v1.assessments.SubjectRef;
import platform.schemaecosystem.v1.schemafacts.ConfigScope;
import platform.schemaecosystem.v1.schemafacts.SchemaFact;

/**
 * Motor de evaluación (docs/diario/04 §7, familia {@code assessments}). Clase pura, sin E/S, como
 * {@code Pipeline}: recibe hechos en orden y devuelve las evaluaciones que producen. El estado
 * (versiones, compatibilidad) se reconstruye <b>solo</b> con los hechos (D-75): releer el topic
 * de hechos desde el principio reproduce exactamente las mismas evaluaciones, con los mismos
 * {@code eventId}, y por eso la publicación es idempotente.
 *
 * <p>Las reglas de cambio deciden con {@code vsInUse} (ruleset 3, C-2, docs/diario/08 §8): la mitad de los lectores
 * compara desde la <b>base</b> (el último rollout COMPLETED, o todas las vivas si no hay) y la de los datos desde el
 * <b>suelo del wire</b> en el instante del registro (o todas las vivas y las borradas por encima de la base, si no hay
 * datos del wire). {@code vsPrevious}, {@code vsLive} y {@code vsAll} se siguen publicando como información.
 * <ul>
 *   <li>{@code UNANNOUNCED_BACKWARD_CHANGE}: versión registrada que es BACKWARD_ONLY frente a lo que está en uso
 *       <b>sin un rollout aprobado que la cubra</b> (ruleset 2, D-117). Con rollout no es una violación: la
 *       evaluación queda enlazada a él ({@code coordinatedByRollout}).</li>
 *   <li>{@code BREAKING_CHANGE}: versión registrada incompatible en ambos sentidos frente a lo que está en uso.</li>
 *   <li>{@code SOFT_DELETE_BYPASS}: frente a los lectores en uso pasa FORWARD, pero contando también las versiones
 *       soft-deleted <b>por encima de la base</b> no: un borrado ha evitado la comprobación (docs/diario/05 §6d). Las
 *       borradas por debajo de la base ya no tienen lectores: borrarlas es limpieza (docs/diario/08 §8.6).</li>
 *   <li>{@code COMPAT_DRIFT}: la compatibilidad efectiva deja de ser FORWARD* o FULL*. Bajar a BACKWARD con un
 *       rollout aprobado es la excepción autorizada y no se denuncia (ruleset 2); {@code NONE}, siempre.</li>
 *   <li>{@code SUBJECT_WITHOUT_EXPLICIT_COMPAT}: versión registrada en un subject sin compatibilidad propia.</li>
 *   <li>{@code COMPAT_WINDOW_CLOSED} (no es una violación): cierre de una ventana fuera de política, con su
 *       duración y las versiones registradas dentro.</li>
 * </ul>
 * Añadir una regla no cambia {@link #RULESET_VERSION}: los ids llevan el {@code ruleId}, así que relanzar el
 * motor <em>rellena</em> con la regla nueva el historial ya evaluado sin tocar lo publicado (D-92). Cambiar la
 * <em>semántica</em> de una regla existente sí la sube (la 2 cruza con los rollouts, D-117): sus eventos llevan ids
 * nuevos y los de la 1 quedan como historia; quien consuma debe filtrar por la versión vigente.
 */
public final class AssessmentEngine {

    /** Alias de {@link io.github.pabloterrobav.avrorollout.common.Rulesets#ASSESSMENTS}. */
    public static final String RULESET_VERSION = io.github.pabloterrobav.avrorollout.common.Rulesets.ASSESSMENTS;
    private static final String COMPONENT = "avro-assessor";
    /** Compatibilidad por defecto de Confluent SR si no hay configuración global. */
    private static final String SR_DEFAULT_COMPAT = "BACKWARD";

    private record Entry(int schemaId, Schema schema, boolean deleted, String contentFingerprint,
                         boolean fromSnapshot, String factEventId) {
        Entry withDeleted(boolean d) {
            return new Entry(schemaId, schema, d, contentFingerprint, fromSnapshot, factEventId);
        }
    }

    /** Ventana fuera de política abierta en un subject. */
    private static final class Window {
        final long openedAt;
        final String openedBy;
        final String rolloutId;
        String compat;
        final List<Integer> versions = new ArrayList<>();

        Window(long openedAt, String openedBy, String compat, String rolloutId) {
            this.openedAt = openedAt;
            this.openedBy = openedBy;
            this.compat = compat;
            this.rolloutId = rolloutId;
        }
    }

    private final String cluster;
    private final String version;
    private final Map<String, TreeMap<Integer, Entry>> versions = new HashMap<>();
    private final Map<String, String> subjectCompat = new HashMap<>();
    /** Clasificación frente a lo que está en uso ({@code vsInUse}), por "subject#versión": la usa el juicio del wire. */
    private final Map<String, ChangeClassification> inUseClass = new HashMap<>();
    private final Map<String, Window> windows = new HashMap<>();
    private final RolloutCoverage coverage;
    private final WireTimeline.Floors floors;
    private String globalCompat;

    public AssessmentEngine(String cluster, String componentVersion) {
        this(cluster, componentVersion, RolloutCoverage.NONE);
    }

    /** @param coverage qué rollouts aprobados cubrían cada subject en cada instante (D-117) */
    public AssessmentEngine(String cluster, String componentVersion, RolloutCoverage coverage) {
        this(cluster, componentVersion, coverage, WireTimeline.Floors.NONE);
    }

    /**
     * @param coverage qué rollouts cubrían cada subject en cada instante (D-117) y cuál movió la base (§8.4)
     * @param floors   el suelo del wire de cada subject en cada instante (§8.5)
     */
    public AssessmentEngine(String cluster, String componentVersion, RolloutCoverage coverage,
                            WireTimeline.Floors floors) {
        this.cluster = cluster;
        this.version = componentVersion;
        this.coverage = coverage;
        this.floors = floors;
    }

    private String rolloutAt(String subject, SchemaFact f) {
        return subject == null ? null : coverage.activeRollout(subject, f.getHeader().getOccurredAt()).orElse(null);
    }

    /** Clasificación de la versión frente a lo que estaba en uso cuando se registró ({@code vsInUse}), si se ha evaluado. */
    public java.util.Optional<ChangeClassification> inUseClassOf(String subject, int version) {
        return java.util.Optional.ofNullable(inUseClass.get(subject + "#" + version));
    }

    public List<SchemaAssessment> onFact(SchemaFact f, long observedAt) {
        List<SchemaAssessment> out = new ArrayList<>();
        String subject = f.getSubjectName();
        switch (f.getHeader().getEventType()) {
            case VERSION_REGISTERED -> {
                if (subject == null) {
                    break;
                }
                var v = f.getVersionRegistered();
                TreeMap<Integer, Entry> known = versions.computeIfAbsent(subject, s -> new TreeMap<>());
                Schema schema = parse(v.getSchemaText());
                String force = effectiveCompat(subject);
                Result r = assess(subject, schema, v.getVersion(), known, f.getHeader().getOccurredAt());
                inUseClass.put(subject + "#" + v.getVersion(),
                        r.inUse() != null ? r.inUse().getChangeClass() : r.live().getChangeClass());
                String rollout = rolloutAt(subject, f);
                out.add(classified(f, observedAt, v.getVersion(), v.getSchemaId(), v.getContentFingerprint(),
                        false, force, r, rollout));
                out.addAll(violations(f, observedAt, v.getVersion(), r, rollout));
                if (!subjectCompat.containsKey(subject)) {
                    out.add(violation(f, observedAt, List.of(f.getHeader().getEventId()),
                            "SUBJECT_WITHOUT_EXPLICIT_COMPAT", Severity.WARNING, v.getVersion(),
                            "el subject no tiene compatibilidad propia; se aplica %s (global o por defecto del SR)"
                                    .formatted(force),
                            Map.of("effective", force)));
                }
                Window w = windows.get(subject);
                if (w != null) {
                    w.versions.add(v.getVersion());
                }
                known.put(v.getVersion(), new Entry(v.getSchemaId(), schema, false, v.getContentFingerprint(),
                        false, f.getHeader().getEventId()));
            }
            case VERSION_SOFT_DELETED -> mutate(subject, m -> {
                var e = m.get(f.getVersionSoftDeleted().getVersion());
                if (e != null) {
                    m.put(f.getVersionSoftDeleted().getVersion(), e.withDeleted(true));
                }
            });
            case VERSION_HARD_DELETED -> mutate(subject, m -> m.remove(f.getVersionHardDeleted().getVersion()));
            case SUBJECT_DELETED -> mutate(subject, m -> {
                Integer upTo = f.getSubjectDeleted().getUpToVersion();
                var affected = upTo == null ? m : m.headMap(upTo, true);
                affected.replaceAll((ver, e) -> e.withDeleted(true));
            });
            case COMPATIBILITY_CHANGED -> {
                var c = f.getCompatibilityChanged();
                setCompat(c.getScope() == ConfigScope.GLOBAL ? null : subject, c.getTo());
                out.addAll(drift(f, observedAt, subject, c.getFrom(), c.getTo(), c.getScope(), rolloutAt(subject, f)));
                if (c.getScope() != ConfigScope.GLOBAL && subject != null) {
                    trackWindow(f, observedAt, subject, out);
                }
            }
            case STATE_OBSERVED -> {
                var s = f.getStateObserved();
                setCompat(s.getScope() == ConfigScope.GLOBAL ? null : subject, s.getCompatibility());
                if (subject != null && s.getScope() != ConfigScope.GLOBAL && !inPolicy(effectiveCompat(subject))) {
                    windows.putIfAbsent(subject, new Window(f.getHeader().getOccurredAt().toEpochMilli(),
                            f.getHeader().getEventId(), effectiveCompat(subject), rolloutAt(subject, f)));
                }
                if (subject != null) {
                    TreeMap<Integer, Entry> snap = new TreeMap<>();
                    versions.put(subject, snap);
                    var sorted = new ArrayList<>(s.getVersions());
                    sorted.sort((a, b) -> Integer.compare(a.getVersion(), b.getVersion()));
                    String force = effectiveCompat(subject);
                    for (var o : sorted) {
                        Schema schema = parse(o.getSchemaText());
                        Result r = assess(subject, schema, o.getVersion(), snap, f.getHeader().getOccurredAt());
                        out.add(classified(f, observedAt, o.getVersion(), o.getSchemaId(),
                                o.getContentFingerprint(), true, force, r, null));
                        snap.put(o.getVersion(), new Entry(o.getSchemaId(), schema, o.getDeleted(),
                                o.getContentFingerprint(), true, f.getHeader().getEventId()));
                    }
                }
            }
            default -> { }
        }
        return out;
    }

    // ---- ventanas -----------------------------------------------------------------------------

    private static boolean inPolicy(String compat) {
        return compat.startsWith("FORWARD") || compat.startsWith("FULL");
    }

    /** Abre la ventana al salir de política y la cierra, emitiendo el evento, al volver. */
    private void trackWindow(SchemaFact f, long observedAt, String subject, List<SchemaAssessment> out) {
        String effective = effectiveCompat(subject);
        Window w = windows.get(subject);
        if (!inPolicy(effective)) {
            if (w == null) {
                windows.put(subject, new Window(f.getHeader().getOccurredAt().toEpochMilli(),
                        f.getHeader().getEventId(), effective, rolloutAt(subject, f)));
            } else {
                w.compat = effective;
            }
        } else if (w != null) {
            windows.remove(subject);
            long closed = f.getHeader().getOccurredAt().toEpochMilli();
            var body = CompatWindowClosed.newBuilder()
                    .setOpenedAt(java.time.Instant.ofEpochMilli(w.openedAt))
                    .setClosedAt(java.time.Instant.ofEpochMilli(closed)).setDurationMs(closed - w.openedAt)
                    .setCompatibility(w.compat).setVersionsRegistered(w.versions)
                    .setOpenedByEventId(w.openedBy).setCoordinatedByRollout(w.rolloutId).build();
            out.add(base(f, observedAt, AssessmentType.COMPAT_WINDOW_CLOSED, "COMPAT_WINDOW_CLOSED",
                    List.of(f.getHeader().getEventId(), w.openedBy)).setCompatWindowClosed(body).build());
        }
    }

    // ---- estado -------------------------------------------------------------------------------

    private void mutate(String subject, java.util.function.Consumer<TreeMap<Integer, Entry>> change) {
        if (subject != null && versions.containsKey(subject)) {
            change.accept(versions.get(subject));
        }
    }

    private void setCompat(String subjectOrNullForGlobal, String value) {
        if (subjectOrNullForGlobal == null) {
            globalCompat = value;
        } else if (value == null) {
            subjectCompat.remove(subjectOrNullForGlobal);
        } else {
            subjectCompat.put(subjectOrNullForGlobal, value);
        }
    }

    private String effectiveCompat(String subject) {
        String s = subjectCompat.get(subject);
        if (s != null) {
            return s;
        }
        return globalCompat != null ? globalCompat : SR_DEFAULT_COMPAT;
    }

    // ---- comparación --------------------------------------------------------------------------

    /**
     * @param inUse     null si el candidato no se pudo leer
     * @param bypassed  la mitad de los lectores contando también las soft-deleted por encima de la base (§8.6)
     */
    private record Result(Comparison previous, Comparison live, Comparison all, InUseComparison inUse,
                          InUseHalf bypassed, Set<String> basedOn) {
    }

    private Result assess(String subject, Schema candidate, int version, TreeMap<Integer, Entry> known, Instant at) {
        Set<String> basedOn = new LinkedHashSet<>();
        List<Existing> prev = new ArrayList<>();
        List<Existing> live = new ArrayList<>();
        List<Existing> all = new ArrayList<>();
        List<Integer> skippedPrev = new ArrayList<>();
        List<Integer> skippedLive = new ArrayList<>();
        List<Integer> skippedAll = new ArrayList<>();
        Integer lastLive = null;
        for (var e : known.headMap(version).entrySet()) {
            if (!e.getValue().deleted()) {
                lastLive = e.getKey();
            }
        }
        for (var e : known.headMap(version).entrySet()) {
            Entry x = e.getValue();
            basedOn.add(x.factEventId());
            if (x.schema() == null) {
                skippedAll.add(e.getKey());
                if (!x.deleted()) {
                    skippedLive.add(e.getKey());
                }
                if (e.getKey().equals(lastLive)) {
                    skippedPrev.add(e.getKey());
                }
                continue;
            }
            Existing ex = new Existing(e.getKey(), x.schema());
            all.add(ex);
            if (!x.deleted()) {
                live.add(ex);
            }
            if (e.getKey().equals(lastLive)) {
                prev.add(ex);
            }
        }
        Optional<RolloutCoverage.Completed> base = coverage.lastCompleted(subject, at);
        OptionalInt floor = floors.floorAt(subject, at);
        int baseVersion = base.map(RolloutCoverage.Completed::version).orElse(Integer.MIN_VALUE);
        var before = known.headMap(version);
        // lectores: las vivas desde la base
        var readers = before.entrySet().stream().filter(e -> !e.getValue().deleted() && e.getKey() >= baseVersion).toList();
        // lo mismo con las borradas por encima de la base: si difiere, un borrado coló el cambio
        var readersAll = before.entrySet().stream().filter(e -> e.getKey() >= baseVersion).toList();
        // datos: todas las que el wire puede tener desde su suelo (borradas incluidas); sin wire, las vivas y las
        // borradas por encima de la base
        var data = floor.isPresent()
                ? before.entrySet().stream().filter(e -> e.getKey() >= floor.getAsInt()).toList()
                : before.entrySet().stream().filter(e -> !e.getValue().deleted() || e.getKey() >= baseVersion).toList();
        InUseHalf readersHalf = half(candidate, readers, true,
                base.isPresent() ? InUseBasis.COMPLETED_ROLLOUT : InUseBasis.ALL_LIVE,
                base.isPresent() ? Integer.valueOf(base.get().version()) : first(readers),
                base.map(RolloutCoverage.Completed::rolloutId).orElse(null));
        InUseHalf bypassed = half(candidate, readersAll, true, readersHalf.getBasis(), readersHalf.getFromVersion(),
                readersHalf.getRolloutId());
        InUseHalf dataHalf = half(candidate, data, false,
                floor.isPresent() ? InUseBasis.WIRE_FLOOR : InUseBasis.ALL_LIVE,
                floor.isPresent() ? Integer.valueOf(floor.getAsInt()) : first(data), null);
        InUseComparison inUse = candidate == null ? null : InUseComparison.newBuilder()
                .setChangeClass(combined(readersHalf, dataHalf)).setReaders(readersHalf).setData(dataHalf).build();
        return new Result(compare(candidate, prev, skippedPrev), compare(candidate, live, skippedLive),
                compare(candidate, all, skippedAll), inUse, bypassed, basedOn);
    }

    private static Integer first(List<Map.Entry<Integer, Entry>> set) {
        return set.isEmpty() ? null : set.get(0).getKey();
    }

    /**
     * Una mitad de {@code vsInUse}: {@code forward} = lectores (lector existente, escritor el candidato); si no,
     * datos (lector el candidato, escritor existente). Sin versiones que comparar es compatible.
     */
    private static InUseHalf half(Schema candidate, List<Map.Entry<Integer, Entry>> set, boolean forward,
                                  InUseBasis basis, Integer from, String rolloutId) {
        List<Existing> against = new ArrayList<>();
        List<Integer> skipped = new ArrayList<>();
        for (var e : set) {
            if (e.getValue().schema() == null) {
                skipped.add(e.getKey());
            } else {
                against.add(new Existing(e.getKey(), e.getValue().schema()));
            }
        }
        boolean ok = true;
        List<String> reasons = List.of();
        if (candidate != null && !against.isEmpty()) {
            Classification c = CompatibilityClassifier.classify(candidate, against);
            var d = forward ? c.forward() : c.backward();
            ok = d.ok();
            reasons = d.reasons();
        }
        return InUseHalf.newBuilder().setBasis(basis).setFromVersion(from).setRolloutId(rolloutId)
                .setComparedWith(against.stream().map(Existing::version).toList()).setSkippedVersions(skipped)
                .setCompatible(ok).setReasons(reasons).build();
    }

    /** Las dos mitades juntas, con el mismo criterio que {@link #compare}: sin nada legible, NO_BASELINE o UNKNOWN. */
    private static ChangeClassification combined(InUseHalf readers, InUseHalf data) {
        if (readers.getComparedWith().isEmpty() && data.getComparedWith().isEmpty()) {
            return readers.getSkippedVersions().isEmpty() && data.getSkippedVersions().isEmpty()
                    ? ChangeClassification.NO_BASELINE : ChangeClassification.UNKNOWN;
        }
        boolean backward = data.getCompatible();
        boolean forward = readers.getCompatible();
        return backward && forward ? ChangeClassification.FULL
                : backward ? ChangeClassification.BACKWARD_ONLY
                : forward ? ChangeClassification.FORWARD_ONLY : ChangeClassification.BREAKING;
    }

    /** NO_BASELINE si no había nada que comparar; UNKNOWN si había pero no se pudo leer. */
    private static Comparison compare(Schema candidate, List<Existing> against, List<Integer> skipped) {
        ChangeClassification cls;
        List<String> reasons = List.of();
        List<Integer> compared = List.of();
        if (candidate == null) {
            cls = ChangeClassification.UNKNOWN;
        } else if (against.isEmpty()) {
            cls = skipped.isEmpty() ? ChangeClassification.NO_BASELINE : ChangeClassification.UNKNOWN;
        } else {
            Classification c = CompatibilityClassifier.classify(candidate, against);
            cls = ChangeClassification.valueOf(c.changeClass().name());
            List<String> rs = new ArrayList<>(c.backward().reasons());
            rs.addAll(c.forward().reasons());
            reasons = rs;
            compared = c.comparedWith();
        }
        return Comparison.newBuilder().setChangeClass(cls).setComparedWith(compared)
                .setSkippedVersions(skipped).setReasons(reasons).build();
    }

    /** «desde la v2, por el rollout X», «todas las vivas», «suelo del wire: v3». */
    private static String basis(InUseHalf h) {
        String from = h.getFromVersion() == null ? "" : " desde la v" + h.getFromVersion();
        return switch (h.getBasis()) {
            case COMPLETED_ROLLOUT -> "base del rollout " + h.getRolloutId() + from;
            case WIRE_FLOOR -> "suelo del wire" + from;
            case ALL_LIVE -> "todas las vivas" + from;
            default -> "?";
        };
    }

    // ---- construcción de eventos --------------------------------------------------------------

    private SchemaAssessment classified(SchemaFact f, long observedAt, int ver, Integer schemaId, String contentFp,
                                        boolean fromSnapshot, String force, Result r, String rollout) {
        List<String> basedOn = new ArrayList<>(List.of(f.getHeader().getEventId()));
        r.basedOn().stream().filter(id -> !basedOn.contains(id)).forEach(basedOn::add);
        var body = SchemaChangeClassified.newBuilder().setVersion(ver).setSchemaId(schemaId)
                .setContentFingerprint(contentFp).setFromSnapshot(fromSnapshot).setCompatibilityInForce(force)
                .setVsPrevious(r.previous()).setVsLive(r.live()).setVsAll(r.all())
                .setCoordinatedByRollout(rollout).setVsInUse(r.inUse()).build();
        return base(f, observedAt, AssessmentType.SCHEMA_CHANGE_CLASSIFIED,
                "SCHEMA_CHANGE_CLASSIFIED/v" + ver, basedOn).setSchemaChangeClassified(body).build();
    }

    private List<SchemaAssessment> violations(SchemaFact f, long observedAt, int ver, Result r, String rollout) {
        List<SchemaAssessment> out = new ArrayList<>();
        if (r.inUse() == null) {
            return out; // el esquema no se pudo leer: nada que juzgar
        }
        ChangeClassification inUse = r.inUse().getChangeClass();
        InUseHalf readers = r.inUse().getReaders();
        InUseHalf data = r.inUse().getData();
        List<String> basedOn = new ArrayList<>(List.of(f.getHeader().getEventId()));
        r.basedOn().stream().filter(id -> !basedOn.contains(id)).forEach(basedOn::add);
        Map<String, String> details = new TreeMap<>(Map.of(
                "readers", basis(readers), "readersComparedWith", readers.getComparedWith().toString(),
                "data", basis(data), "dataComparedWith", data.getComparedWith().toString()));
        if (readers.getRolloutId() != null) {
            details.put("baseRollout", readers.getRolloutId());
        }
        if (inUse == ChangeClassification.BACKWARD_ONLY && rollout == null) {
            out.add(violation(f, observedAt, basedOn, "UNANNOUNCED_BACKWARD_CHANGE", Severity.WARNING, ver,
                    "v%d solo es compatible hacia atrás frente a lo que está en uso (lectores: %s) y no hay un rollout aprobado que lo cubra"
                            .formatted(ver, basis(readers)), details));
        } else if (inUse == ChangeClassification.BREAKING) {
            out.add(violation(f, observedAt, basedOn, "BREAKING_CHANGE", Severity.CRITICAL, ver,
                    "v%d es incompatible en ambos sentidos frente a lo que está en uso (lectores: %s; datos: %s)"
                            .formatted(ver, basis(readers), basis(data)), details));
        }
        if (readers.getCompatible() && !r.bypassed().getCompatible()) {
            var deleted = new ArrayList<>(r.bypassed().getComparedWith());
            deleted.removeAll(readers.getComparedWith());
            var bypass = new TreeMap<>(details);
            bypass.put("deletedAboveBase", deleted.toString());
            bypass.put("vsLive", r.live().getChangeClass().name());
            bypass.put("vsAll", r.all().getChangeClass().name());
            out.add(violation(f, observedAt, basedOn, "SOFT_DELETE_BYPASS", Severity.CRITICAL, ver,
                    "v%d pasa FORWARD frente a los lectores en uso, pero no contando las versiones borradas %s: un soft delete evitó la comprobación"
                            .formatted(ver, deleted), bypass));
        }
        return out;
    }

    private List<SchemaAssessment> drift(SchemaFact f, long observedAt, String subject, String from, String to,
                                         ConfigScope scope, String rollout) {
        String effective = to != null ? to : (scope == ConfigScope.GLOBAL ? SR_DEFAULT_COMPAT : effectiveCompat(subject));
        if (effective.startsWith("FORWARD") || effective.startsWith("FULL")) {
            return List.of();
        }
        if (rollout != null && scope != ConfigScope.GLOBAL && effective.startsWith("BACKWARD")) {
            return List.of(); // la excepción autorizada: ventana BACKWARD con rollout aprobado (D-117)
        }
        Severity sev = effective.startsWith("NONE") ? Severity.CRITICAL : Severity.WARNING;
        return List.of(violation(f, observedAt, List.of(f.getHeader().getEventId()), "COMPAT_DRIFT", sev, null,
                "la compatibilidad efectiva (%s) deja de ser FORWARD*/FULL*".formatted(effective),
                Map.of("scope", String.valueOf(scope), "from", String.valueOf(from), "to", String.valueOf(to),
                        "effective", effective)));
    }

    private SchemaAssessment violation(SchemaFact f, long observedAt, List<String> basedOn, String ruleId,
                                       Severity sev, Integer ver, String message, Map<String, String> details) {
        var body = PolicyViolation.newBuilder().setRuleId(ruleId).setSeverity(sev).setMessage(message)
                .setVersion(ver).setDetails(details).build();
        String suffix = "POLICY_VIOLATION_DETECTED/" + ruleId;
        return base(f, observedAt, AssessmentType.POLICY_VIOLATION_DETECTED, suffix, basedOn)
                .setPolicyViolation(body).build();
    }

    private SchemaAssessment.Builder base(SchemaFact f, long observedAt, AssessmentType type, String idSuffix,
                                          List<String> basedOn) {
        var h = f.getHeader();
        String id = EventIds.v5(cluster + "/assess/" + RULESET_VERSION + "/" + h.getEventId() + "/" + idSuffix);
        var header = EventHeader.newBuilder().setEventId(id).setEventType(type)
                .setOccurredAt(h.getOccurredAt()).setObservedAt(java.time.Instant.ofEpochMilli(observedAt))
                .setSource(EventSource.newBuilder().setComponent(COMPONENT).setInstance(cluster).setVersion(version).build())
                .setSourcePosition(h.getSourcePosition()).setCorrelationId(h.getCorrelationId())
                .setCausationId(h.getEventId()).build();
        var s = f.getSubjectRef();
        var ref = SubjectRef.newBuilder().setCluster(s.getCluster()).setDomain(s.getDomain())
                .setSubject(s.getSubject()).setMajorVersion(s.getMajorVersion()).build();
        return SchemaAssessment.newBuilder().setHeader(header).setSubjectRef(ref).setSubjectName(f.getSubjectName())
                .setBasedOn(basedOn).setRulesetVersion(RULESET_VERSION);
    }

    private static Schema parse(String text) {
        if (text == null) {
            return null;
        }
        try {
            return new Schema.Parser().parse(text);
        } catch (SchemaParseException e) {
            return null;
        }
    }
}
