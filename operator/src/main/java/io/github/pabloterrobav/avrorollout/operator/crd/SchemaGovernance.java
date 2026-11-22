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
 * La plataforma de un cluster de Kafka (docs/diario/08 §4.5). Vive en el namespace del {@code Kafka} de Strimzi y la crea el
 * equipo de plataforma. El operador genera los seis procesos (un {@code Deployment} cada uno), su configuración, su
 * propia identidad ({@code KafkaUser avro-operator}) y registra los contratos de los topics de plataforma.
 */
@Group("avrorollout.pablo-terrobav.github.io")
@Version("v1alpha1")
@ShortNames("sgov")
public class SchemaGovernance extends CustomResource<SchemaGovernance.Spec, SchemaGovernance.Status>
        implements Namespaced {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Spec {
        /** Nombre lógico del cluster: prefijo de los topics de plataforma ({@code <cluster>.platform.*}). */
        @Required
        public String cluster;
        /** El {@code Kafka} de Strimzi, en este namespace. */
        @Required
        public String kafkaRef;
        /** Puerto del listener interno con mTLS (por defecto 9093). */
        public Integer listenerPort;
        @Required
        public String schemaRegistryUrl;
        /** Imagen de la plataforma (por defecto {@code avro-schema-rollout:dev}). */
        public String image;
        /** La política y los tiempos ({@code rollout.minNoticeBusinessDays}, {@code loop.seconds}…). */
        public Map<String, String> settings;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Status {
        public Long observedGeneration;
        @PrinterColumn(name = "PHASE")
        public String phase;
        @PrinterColumn(name = "COMPONENTS")
        public String componentsReady;
        public String message;
        /** Proceso → réplicas listas / deseadas. */
        public Map<String, String> components;
        /** Subject del contrato → schema id. */
        public Map<String, Integer> contracts;
        public List<Condition> conditions;
    }
}
