package io.github.pabloterrobav.avrorollout.notify;

import java.util.List;
import java.util.Map;

/**
 * Plantillas deterministas (docs/diario/03 §8). Mismos parámetros, mismo texto: lo que se entrega se puede reproducir.
 * Un redactor con agente (docs/diario/04: {@code renderedBy=AGENT}) usaría los mismos {@code params} y dejaría su
 * modelo y versión de prompt en el evento.
 */
public final class TemplateRenderer {

    public static final String VERSION = "1";

    public record Rendered(String title, String text) {
    }

    private TemplateRenderer() {
    }

    public static Rendered render(String template, Map<String, String> p) {
        String subject = p.getOrDefault("subject", "?");
        String d = p.getOrDefault("releaseDate", "?");
        return switch (template) {
            case "ASSESSMENT" -> renderAssessment(p, subject);
            case "ASSESSMENT_DIGEST" -> renderDigest(p, subject);
            case "ANNOUNCED" -> new Rendered("[Rollout] Actualiza tu lector de " + subject + " antes del " + d,
                    ("Se ha registrado la v%s de %s con un cambio solo compatible hacia atrás: %s.\n"
                            + "Los consumidores deben actualizar su esquema de lectura ANTES de la fecha D (%s); el productor "
                            + "no liberará hasta que todos confirmen.\nCómo confirmar, según cómo lea tu consumidor (C-3):\n"
                            + "- VERIFIED: si lee con un esquema propio (clases generadas o un .avsc), envíalo; el coordinador "
                            + "comprueba que lee la v%s y las versiones que siguen en los topics.\n"
                            + "- DECLARED: si lee sin esquema fijo (GenericRecord, Kafka Connect, ksqlDB, Flink), declara que "
                            + "está preparado.\n"
                            + "- NOT_AFFECTED: si no deserializa el contenido (MirrorMaker, sinks de bytes, monitorización, "
                            + "groups de prueba), decláralo con una justificación.\nRollout: %s")
                            .formatted(p.get("version"), subject, p.getOrDefault("reason", "(sin motivo)"), d, p.get("version"),
                                    p.get("rolloutId")));
            case "ACK_REJECTED" -> new Rendered("[Rollout] Tu confirmación para " + subject + " no es válida",
                    "Tu ack (%s) como %s se ha rechazado:\n- %s\nCorrige el esquema o la justificación y vuelve a enviarlo. Rollout: %s"
                            .formatted(p.get("ackType"), p.get("participant"), p.getOrDefault("reasons", "?").replace("; ", "\n- "),
                                    p.get("rolloutId")));
            case "PROGRESS" -> new Rendered("[Rollout] " + subject + ": " + p.get("progress") + " confirmados",
                    "%s ha enviado un ack %s (%s). Progreso: %s. Pendientes: %s."
                            .formatted(p.get("participant"), p.get("ackType"), p.get("result"), p.get("progress"),
                                    p.getOrDefault("pending", "ninguno")));
            case "READY" -> new Rendered("[Rollout] " + subject + " listo: puedes liberar",
                    "Todos los participantes han confirmado o han sido dispensados. Ya puedes liberar la v%s. "
                            .formatted(p.get("version")) + "Aceptados: " + p.getOrDefault("accepted", "-")
                            + ". Dispensados: " + p.getOrDefault("waived", "-") + ". Rollout: " + p.get("rolloutId"));
            case "REMINDER" -> new Rendered("[Rollout] Recordatorio " + p.get("threshold") + ": " + subject,
                    "%s hasta la fecha D (%s) y aún no has confirmado el cambio de %s (v%s). Rollout: %s"
                            .formatted("1".equals(p.get("daysLeft")) ? "Queda 1 día" : "Quedan " + p.get("daysLeft") + " días",
                                    d, subject, p.get("version"), p.get("rolloutId")));
            case "OVERDUE" -> new Rendered("[Rollout] VENCIDO: " + subject,
                    "Ha llegado la fecha D (%s) sin que todos hayan confirmado. Pendientes: %s.\nOpciones: ampliar el plazo, "
                            .formatted(d, p.getOrDefault("pending", "?"))
                            + "dispensar a los pendientes (waiver) o cancelar. Rollout: " + p.get("rolloutId"));
            case "EXTENDED" -> new Rendered("[Rollout] Nuevo plazo para " + subject + ": " + d,
                    "La fecha D pasa de %s a %s (%s). Si no has confirmado, tienes más tiempo. Rollout: %s"
                            .formatted(p.get("previousReleaseDate"), d, p.getOrDefault("reason", "-"), p.get("rolloutId")));
            case "VIOLATION" -> new Rendered("[Rollout] VIOLACIÓN: v" + p.get("version") + " de " + subject + " ya está en el wire",
                    "Se han visto mensajes con la v%s de %s (primera vez: %s) ANTES de que el rollout estuviera listo. Pendientes de confirmar: %s.\nLos consumidores pendientes pueden fallar ya. Opciones: que el productor revierta, o que los pendientes actualicen cuanto antes. Rollout: %s"
                            .formatted(p.get("version"), subject, p.get("firstSeenAt"), p.getOrDefault("pending", "?"), p.get("rolloutId")));
            case "RELEASED" -> new Rendered("[Rollout] " + subject + ": v" + p.get("version") + " liberada",
                    "El productor ha liberado la v%s. Si ves lag o errores en tus consumidores, avisa al equipo productor. Rollout: %s"
                            .formatted(p.get("version"), p.get("rolloutId")));
            case "ANOMALY" -> new Rendered("[Rollout] Anomalía tras liberar " + subject + ": " + p.get("participant"),
                    "Tras liberar la v%s, %s muestra una anomalía (%s: %s).\nRevisa el consumidor; si es por el cambio, el productor puede revertir (rollback seguro). El rollout no se completará solo mientras haya anomalías. Rollout: %s"
                            .formatted(p.get("version"), p.get("participant"), p.get("kind"), p.get("detail"), p.get("rolloutId")));
            case "ROLLED_BACK" -> new Rendered("[Rollout] " + subject + ": revertido",
                    "El productor ha vuelto a la versión anterior (%s). Los consumidores ya leen la v%s y entienden los datos anteriores: no hay que hacer nada. Rollout: %s"
                            .formatted(p.getOrDefault("reason", "-"), p.get("version"), p.get("rolloutId")));
            case "COMPLETED" -> new Rendered("[Rollout] " + subject + ": completado",
                    ("El rollout de la v%s ha terminado. Los mensajes de versiones anteriores pueden seguir en los topics "
                            + "hasta que caduquen: el suelo real del subject lo indica el sampler del wire (C-4). Rollout: %s")
                            .formatted(p.get("version"), p.get("rolloutId")));
            case "CANCELLED" -> new Rendered("[Rollout] " + subject + ": cancelado",
                    "El rollout se ha cancelado (%s).%s Rollout: %s".formatted(p.getOrDefault("reason", "-"),
                            p.containsKey("softDeleteVersion")
                                    ? " Hay que hacer soft delete de la v" + p.get("softDeleteVersion")
                                    + " para que la siguiente evolución no se compare con ella." : "",
                            p.get("rolloutId")));
            default -> new Rendered("[Rollout] " + subject, "Plantilla desconocida: " + template);
        };
    }

    /** Aviso de un juicio sin rollout: lo que pasó, qué se espera de quien lo recibe y los detalles. */
    private static Rendered renderAssessment(Map<String, String> p, String subject) {
        String rule = p.getOrDefault("rule", "?");
        StringBuilder details = new StringBuilder();
        new java.util.TreeMap<>(p).forEach((k, v) -> {
            if (k.startsWith("detail.")) {
                details.append("\n- ").append(label(k.substring(7))).append(": ").append(v);
            }
        });
        return new Rendered("[Evaluación] " + p.getOrDefault("severity", "?") + " " + rule + ": " + subject,
                p.getOrDefault("message", "") + "\n" + hint(rule)
                        + (details.length() == 0 ? "" : "\nDetalles:" + details)
                        + "\nEvaluación: " + p.getOrDefault("assessmentId", "?"));
    }

    /** Resumen de varios juicios del mismo subject: agrupados por regla, con el qué hacer una sola vez por regla. */
    private static Rendered renderDigest(Map<String, String> p, String subject) {
        int n = Integer.parseInt(p.getOrDefault("count", "0"));
        java.util.LinkedHashMap<String, List<String>> byRule = new java.util.LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            String pre = "item.%03d.".formatted(i);
            StringBuilder line = new StringBuilder(p.getOrDefault(pre + "message", ""));
            StringBuilder det = new StringBuilder();
            new java.util.TreeMap<>(p).forEach((k, v) -> {
                if (k.startsWith(pre + "detail.")) {
                    det.append(det.length() == 0 ? "" : ", ").append(label(k.substring((pre + "detail.").length()))).append(": ").append(v);
                }
            });
            if (det.length() > 0) {
                line.append(" [").append(det).append(']');
            }
            byRule.computeIfAbsent(p.getOrDefault(pre + "rule", "?"), r -> new java.util.ArrayList<>()).add(line.toString());
        }
        StringBuilder text = new StringBuilder("Resumen de %d juicio(s) sobre %s:".formatted(n, subject));
        byRule.forEach((rule, lines) -> {
            text.append("\n\n▸ ").append(rule).append(lines.size() > 1 ? " (×" + lines.size() + ")" : "");
            lines.forEach(l -> text.append("\n  - ").append(l));
            String h = hint(rule);
            if (!h.isEmpty()) {
                text.append("\n  ").append(h);
            }
        });
        return new Rendered("[Evaluación] %d aviso(s) sobre %s (%s)".formatted(n, subject, String.join(", ", byRule.keySet())),
                text.toString());
    }

    /** Nombre legible de un detalle de los juicios de cambio (C-2, docs/diario/08 §8.7); los demás, tal cual. */
    private static String label(String key) {
        return switch (key) {
            case "readers" -> "lectores comparados";
            case "readersComparedWith" -> "versiones de los lectores";
            case "data" -> "datos comparados";
            case "dataComparedWith" -> "versiones de los datos";
            case "baseRollout" -> "rollout que movió la base";
            case "deletedAboveBase" -> "borradas por encima de la base";
            default -> key;
        };
    }

    private static String hint(String rule) {
        return switch (rule) {
            case "PREMATURE_SCHEMA_USE" -> "Qué hacer: el productor debe revertir a la versión anterior o completar el rollout; los consumidores afectados pueden fallar al leer esta versión.";
            case "TOPIC_DELETED_WITH_CONSUMERS" -> "Qué hacer: comprueba que el borrado es intencionado; los consumidores vinculados se quedan sin su topic.";
            case "TENANT_ADDED_DURING_ROLLOUT" -> "Qué hacer: revisa si los consumidores del tenant nuevo deben ser participantes del rollout abierto.";
            case "UNANNOUNCED_BACKWARD_CHANGE" -> "Qué hacer: pide un rollout aprobado para este cambio o revierte la versión.";
            case "BREAKING_CHANGE" -> "Qué hacer: la versión rompe a lectores y escritores; revierte o publica una versión mayor nueva. Si solo choca con mensajes antiguos que siguen en el topic (mira «datos»), podrá coordinarse con un rollout cuando caduquen.";
            case "SOFT_DELETE_BYPASS" -> "Qué hacer: se borró una versión que aún puede tener lectores (por encima de la base del último rollout completado) y eso coló el cambio; revisa el borrado y la versión.";
            case "COMPAT_DRIFT" -> "Qué hacer: restaura una compatibilidad FORWARD* o FULL*, salvo excepción coordinada con rollout.";
            case "SUBJECT_WITHOUT_EXPLICIT_COMPAT" -> "Qué hacer: fija la compatibilidad del subject explícitamente.";
            default -> "";
        };
    }
}
