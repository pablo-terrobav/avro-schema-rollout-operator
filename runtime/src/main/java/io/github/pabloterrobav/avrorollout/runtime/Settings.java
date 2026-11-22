package io.github.pabloterrobav.avrorollout.runtime;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Properties;

/**
 * Los ajustes de los procesos, en un solo sitio. Cada uno se lee del fichero {@code .properties} del proceso y se
 * puede sobrescribir con {@code -Dclave=valor} (como siempre se ha hecho en los escenarios): manda {@code -D}.
 *
 * <table>
 *   <caption>Ajustes</caption>
 *   <tr><th>Clave</th><th>Proceso</th><th>Por defecto</th><th>Qué hace</th></tr>
 *   <tr><td>{@code rollout.now}</td><td>coordinador, notificador</td><td>reloj del sistema</td><td>Hora simulada (ISO-8601)</td></tr>
 *   <tr><td>{@code rollout.minNoticeBusinessDays}</td><td>coordinador</td><td>10</td><td>Preaviso mínimo en días laborables</td></tr>
 *   <tr><td>{@code rollout.requiresApproval}</td><td>coordinador</td><td>false</td><td>Exige {@code approve} antes de anunciar</td></tr>
 *   <tr><td>{@code rollout.monitoringSeconds}</td><td>coordinador</td><td>86400</td><td>Ventana de monitorización tras liberar</td></tr>
 *   <tr><td>{@code rollout.lagThreshold}</td><td>coordinador</td><td>1000</td><td>Lag a partir del cual hay anomalía</td></tr>
 *   <tr><td>{@code lineage.wire}</td><td>lineage</td><td>true</td><td>Muestrear schema ids en los tenant topics</td></tr>
 *   <tr><td>{@code lineage.describeProducers}</td><td>lineage</td><td>true</td><td>Usar {@code describeProducers} (exige lectura)</td></tr>
 *   <tr><td>{@code wire.sampleSize}</td><td>lineage</td><td>200</td><td>Registros leídos por partición en el sampler</td></tr>
 *   <tr><td>{@code notify.assessments}</td><td>notificador</td><td>true</td><td>Avisar también de los juicios sin rollout</td></tr>
 *   <tr><td>{@code notify.assessmentMaxAgeHours}</td><td>notificador</td><td>24</td><td>Antigüedad máxima de un juicio para avisarlo</td></tr>
 *   <tr><td>{@code notify.assessmentWindowSeconds}</td><td>notificador</td><td>900</td><td>Ventana del resumen por subject</td></tr>
 *   <tr><td>{@code notify.outbox}</td><td>notificador</td><td>{@code .lab/outbox/<cluster>}</td><td>Buzón del canal del laboratorio</td></tr>
 *   <tr><td>{@code notify.failRecipients}</td><td>notificador</td><td>(ninguno)</td><td>Destinatarios con el canal "caído" (simulación)</td></tr>
 *   <tr><td>{@code loop.seconds}</td><td>modos {@code *-live}</td><td>5</td><td>Segundos entre ciclos</td></tr>
 * </table>
 */
public final class Settings {

    public static final Settings NONE = new Settings(new Properties());

    private final Properties file;

    public Settings(Properties file) {
        this.file = file;
    }

    /** El valor de {@code -Dkey}, si no el del fichero, si no {@code def}. */
    public String string(String key, String def) {
        String v = System.getProperty(key);
        if (v == null) {
            v = file.getProperty(key);
        }
        return v == null || v.isBlank() ? def : v.trim();
    }

    public boolean flag(String key, boolean def) {
        return Boolean.parseBoolean(string(key, String.valueOf(def)));
    }

    public int integer(String key, int def) {
        return Integer.parseInt(string(key, String.valueOf(def)));
    }

    public long number(String key, long def) {
        return Long.parseLong(string(key, String.valueOf(def)));
    }

    /** El reloj del coordinador y el notificador: fijo en {@code rollout.now} si se da (simular el paso del tiempo). */
    public Clock rolloutClock() {
        String now = string("rollout.now", null);
        return now == null ? Clock.systemUTC() : Clock.fixed(Instant.parse(now), ZoneOffset.UTC);
    }
}
