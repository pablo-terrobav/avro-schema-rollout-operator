package io.github.pabloterrobav.avrorollout.check;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

/**
 * Si un evento de cualquiera de las seis familias cumple unas condiciones {@code clave=valor}. Lo usan las
 * demostraciones para comprobarse solas ({@code await}). Función pura.
 *
 * <ul>
 *   <li>{@code subject}: el {@code subjectName} del evento.</li>
 *   <li>{@code type}: el {@code header.eventType}.</li>
 *   <li>Cualquier otra clave: un campo con ese nombre, a cualquier profundidad (solo en los campos no nulos), cuyo
 *       valor sea el indicado. Si el campo es una lista, basta con que lo contenga. Así,
 *       {@code template=VIOLATION}, {@code participant=billing-app} o {@code result=REJECTED} funcionan sin saber en qué
 *       ranura del evento están.</li>
 * </ul>
 */
public final class EventMatcher {

    private EventMatcher() {
    }

    public static boolean matches(GenericRecord event, Map<String, String> conditions) {
        for (var c : conditions.entrySet()) {
            boolean ok = switch (c.getKey()) {
                case "subject" -> c.getValue().equals(str(event.get("subjectName")));
                case "type" -> c.getValue().equals(str(((GenericRecord) event.get("header")).get("eventType")));
                default -> anyField(event, c.getKey(), c.getValue());
            };
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    /**
     * Una línea para mostrar un evento: su tipo y los campos simples de su ranura (la parte no nula, fuera de la
     * cabecera). Las huellas ({@code sha256:…}) y los textos largos se omiten: no se leen a simple vista.
     */
    public static String describe(GenericRecord event) {
        String type = str(((GenericRecord) event.get("header")).get("eventType"));
        Map<String, Object> slot = new LinkedHashMap<>();
        for (Schema.Field f : event.getSchema().getFields()) {
            if (event.get(f.pos()) instanceof GenericRecord r && !f.name().equals("header") && !f.name().equals("subjectRef")) {
                for (Schema.Field g : r.getSchema().getFields()) {
                    Object v = r.get(g.pos());
                    if (v != null && !(v instanceof GenericRecord) && str(v).length() <= 80 && !str(v).startsWith("sha256:")) {
                        slot.put(g.name(), v instanceof Collection<?> l ? l.stream().map(EventMatcher::str).toList() : str(v));
                    }
                }
            }
        }
        return type + " " + slot;
    }

    private static boolean anyField(GenericRecord r, String name, String value) {
        for (Schema.Field f : r.getSchema().getFields()) {
            Object v = r.get(f.pos());
            if (v == null) {
                continue;
            }
            if (f.name().equals(name) && equalsOrContains(v, value)) {
                return true;
            }
            if (v instanceof GenericRecord nested && anyField(nested, name, value)) {
                return true;
            }
            if (v instanceof Collection<?> list) {
                for (Object e : list) {
                    if (e instanceof GenericRecord nested && anyField(nested, name, value)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static boolean equalsOrContains(Object v, String value) {
        if (v instanceof Collection<?> list) {
            return list.stream().anyMatch(e -> value.equals(str(e)));
        }
        return value.equals(str(v));
    }

    private static String str(Object o) {
        return o == null ? null : o.toString();
    }

    /** {@code clave=valor} → mapa, en orden. */
    public static Map<String, String> parse(List<String> args) {
        Map<String, String> out = new LinkedHashMap<>();
        List<String> bad = new ArrayList<>();
        for (String a : args) {
            int i = a.indexOf('=');
            if (i <= 0) {
                bad.add(a);
            } else {
                out.put(a.substring(0, i), a.substring(i + 1));
            }
        }
        if (!bad.isEmpty()) {
            throw new IllegalArgumentException("se esperaba clave=valor: " + bad);
        }
        return out;
    }
}
