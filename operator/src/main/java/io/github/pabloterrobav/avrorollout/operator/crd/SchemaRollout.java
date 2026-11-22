package io.github.pabloterrobav.avrorollout.operator.crd;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.fabric8.crd.generator.annotation.PrinterColumn;
import io.fabric8.generator.annotation.Required;
import io.fabric8.kubernetes.api.model.Condition;
import io.fabric8.kubernetes.api.model.Namespaced;
import io.fabric8.kubernetes.client.CustomResource;
import io.fabric8.kubernetes.model.annotation.Group;
import io.fabric8.kubernetes.model.annotation.ShortNames;
import io.fabric8.kubernetes.model.annotation.Version;
import java.util.List;
import java.util.Map;

/**
 * Una excepción BACKWARD coordinada (docs/diario/08 §4.5). La crea el equipo productor en su namespace. El {@code spec} es lo
 * que se pide (y lo que se cambia después: nueva fecha, liberar, revertir, cancelar); el {@code status} es la proyección
 * de los eventos de rollout de Kafka, que siguen siendo la fuente de verdad.
 */
@Group("avrorollout.pablo-terrobav.github.io")
@Version("v1alpha1")
@ShortNames("srol")
public class SchemaRollout extends CustomResource<SchemaRollout.Spec, SchemaRollout.Status> implements Namespaced {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Spec {
        /** El {@code SchemaGovernance} del cluster. */
        @Required
        public Ref governanceRef;
        @Required
        public String subject;
        /** La fecha D (ISO-8601). Una posterior amplía el plazo; no se acorta. */
        @Required
        public String releaseDate;
        @Required
        public String owner;
        @Required
        public String reason;
        public Participants participants;
        public List<String> contacts;
        /** Motivo de la ampliación cuando cambia {@code releaseDate}. */
        public String extensionReason;
        /** El productor ha liberado (solo vale en READY; si no, lo detecta el wire). */
        public Boolean released;
        /** Revertir tras liberar (con motivo). */
        public Reason rollback;
        /** Cancelar antes de liberar (con motivo). Borrar el recurso también cancela. */
        public Reason cancel;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Participants {
        /** Los consumer groups enlazados al subject según el lineage. */
        public Boolean auto;
        /** Declarados por el productor. */
        public List<String> names;
    }

    public static class Reason {
        @Required
        public String reason;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Status {
        public Long observedGeneration;
        public String rolloutId;
        @PrinterColumn(name = "PHASE")
        public String phase;
        @PrinterColumn(name = "VERSION")
        public Integer announcedVersion;
        @PrinterColumn(name = "RELEASE")
        public String releaseDate;
        /** Participante → PENDING, REJECTED, ACCEPTED o WAIVED. */
        public Map<String, String> participants;
        public List<String> pending;
        public String violationAt;
        public Map<String, String> anomalies;
        /** Lo que espera el operador, en palabras. */
        public String message;
        /** La última orden rechazada por el coordinador (no cambió nada en Kafka). */
        public String lastRejection;
        public List<Condition> conditions;
    }
}
