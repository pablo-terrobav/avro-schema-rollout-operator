package io.github.pabloterrobav.avrorollout.operator.crd;

import io.fabric8.generator.annotation.Required;

/** Referencia a otro recurso por nombre y namespace (los recursos de un rollout viven en namespaces distintos). */
public class Ref {

    @Required
    public String name;
    /** Si falta, el del recurso que hace la referencia. */
    public String namespace;

    public Ref() {
    }

    public Ref(String name, String namespace) {
        this.name = name;
        this.namespace = namespace;
    }

    public String namespaceOr(String fallback) {
        return namespace == null || namespace.isBlank() ? fallback : namespace;
    }
}
