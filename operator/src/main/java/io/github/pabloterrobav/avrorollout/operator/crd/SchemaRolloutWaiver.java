package io.github.pabloterrobav.avrorollout.operator.crd;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.fabric8.crd.generator.annotation.PrinterColumn;
import io.fabric8.generator.annotation.Required;
import io.fabric8.kubernetes.api.model.Namespaced;
import io.fabric8.kubernetes.client.CustomResource;
import io.fabric8.kubernetes.model.annotation.Group;
import io.fabric8.kubernetes.model.annotation.ShortNames;
import io.fabric8.kubernetes.model.annotation.Version;

/** La dispensa de un participante (docs/diario/08 §4.5): la crea gobierno, en su namespace, con justificación. */
@Group("avrorollout.pablo-terrobav.github.io")
@Version("v1alpha1")
@ShortNames("swaiv")
public class SchemaRolloutWaiver extends CustomResource<SchemaRolloutWaiver.Spec, SchemaRolloutWaiver.Status>
        implements Namespaced {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Spec {
        @Required
        public Ref rolloutRef;
        @Required
        public String participant;
        @Required
        public String justification;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Status {
        public Long observedGeneration;
        /** WAITING, APPLIED o INVALID. */
        @PrinterColumn(name = "RESULT")
        public String result;
        public String rolloutId;
        public String message;
    }
}
