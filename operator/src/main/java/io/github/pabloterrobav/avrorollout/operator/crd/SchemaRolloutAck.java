package io.github.pabloterrobav.avrorollout.operator.crd;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.fabric8.crd.generator.annotation.PrinterColumn;
import io.fabric8.generator.annotation.Pattern;
import io.fabric8.generator.annotation.Required;
import io.fabric8.kubernetes.api.model.Namespaced;
import io.fabric8.kubernetes.client.CustomResource;
import io.fabric8.kubernetes.model.annotation.Group;
import io.fabric8.kubernetes.model.annotation.ShortNames;
import io.fabric8.kubernetes.model.annotation.Version;
import java.util.List;

/**
 * La confirmación de un consumidor (docs/diario/08 §4.5). La crea el equipo consumidor en su namespace: el RBAC de Kubernetes
 * decide quién puede confirmar. Límite conocido: sin catálogo, el operador no comprueba que el namespace sea el del
 * consumer group participante.
 */
@Group("avrorollout.pablo-terrobav.github.io")
@Version("v1alpha1")
@ShortNames("sack")
public class SchemaRolloutAck extends CustomResource<SchemaRolloutAck.Spec, SchemaRolloutAck.Status>
        implements Namespaced {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Spec {
        /** El {@code SchemaRollout} (en el namespace del productor). */
        @Required
        public Ref rolloutRef;
        /** El consumer group participante. */
        @Required
        public String participant;
        @Required
        @Pattern("^(VERIFIED|DECLARED|NOT_AFFECTED)$")
        public String type;
        /** El esquema del lector (VERIFIED), en línea… */
        public String reader;
        /** …o en un {@code ConfigMap} de este namespace. */
        public ConfigMapKey readerConfigMap;
        /** Obligatoria para NOT_AFFECTED. */
        public String justification;
    }

    public static class ConfigMapKey {
        @Required
        public String name;
        @Required
        public String key;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Status {
        public Long observedGeneration;
        /** WAITING, ACCEPTED, REJECTED (el lector no vale) o INVALID (la orden no vale). */
        @PrinterColumn(name = "RESULT")
        public String result;
        public String rolloutId;
        public List<String> reasons;
        public String message;
    }
}
