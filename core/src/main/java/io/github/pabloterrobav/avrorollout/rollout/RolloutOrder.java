package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Instant;
import java.util.List;
import platform.schemaecosystem.v1.rolloutevents.AckType;

/**
 * Las órdenes de personas, como datos. La línea de comandos de hoy ({@code clave=valor}) y el operador de mañana (el
 * {@code spec} de un recurso) traducen a estas mismas órdenes, y {@link RolloutOrders#handle} las valida.
 * {@code by} es siempre quién la da.
 */
public sealed interface RolloutOrder {

    String by();

    /**
     * El productor declara un rollout.
     *
     * @param participants declarados ({@code DECLARED_IN_REQUEST})
     * @param observed     calculados con el lineage ({@code OBSERVED})
     */
    record Request(String subjectName, Instant releaseDate, String owner, String reason, List<String> participants,
                   List<String> observed, List<String> contacts, String by) implements RolloutOrder {
    }

    record Approve(String rolloutId, String by) implements RolloutOrder {
    }

    /** @param readerSchemaText solo para {@code VERIFIED}; @param justification obligatoria para {@code NOT_AFFECTED} */
    record Ack(String rolloutId, String participant, AckType type, String readerSchemaText, String justification,
               String by) implements RolloutOrder {
    }

    record Waive(String rolloutId, String participant, String justification, String by) implements RolloutOrder {
    }

    record Extend(String rolloutId, Instant newReleaseDate, String reason, String by) implements RolloutOrder {
    }

    record Released(String rolloutId, String by) implements RolloutOrder {
    }

    record Rollback(String rolloutId, String reason, String by) implements RolloutOrder {
    }

    record Complete(String rolloutId, String by) implements RolloutOrder {
    }

    record Cancel(String rolloutId, String reason, String by) implements RolloutOrder {
    }
}
