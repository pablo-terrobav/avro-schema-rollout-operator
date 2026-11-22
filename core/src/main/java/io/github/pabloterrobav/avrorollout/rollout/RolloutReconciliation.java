package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.AckOutcome;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.ParticipantStatus;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.Status;

/**
 * Qué orden falta para que el estado de un rollout (el fold de Kafka) sea el que pide un recurso de Kubernetes
 * (docs/diario/08 §4.6). Función pura: el operador la llama en cada reconciliación y da <b>como mucho una orden</b>; la
 * siguiente reconciliación ve el estado nuevo y decide la siguiente. Si ya está como se pide, ninguna.
 *
 * <p>Las órdenes que pueden repetirse llevan una clave de idempotencia ({@link Step.Order#key}): reconciliar dos veces
 * el mismo recurso en la misma versión da los mismos {@code eventId}.
 */
public final class RolloutReconciliation {

    private RolloutReconciliation() {
    }

    /**
     * Lo que pide un {@code SchemaRollout}.
     *
     * @param extensionReason motivo de la ampliación cuando la fecha cambia (opcional)
     * @param rollbackReason  no nulo: revertir (solo tras liberar)
     * @param cancelReason    no nulo: cancelar (antes de liberar)
     * @param deleting        el recurso se está borrando (finalizer): se convierte en una cancelación explícita
     */
    public record Desired(String subject, Instant releaseDate, String owner, String reason, List<String> participants,
                          boolean auto, List<String> contacts, String extensionReason, boolean released,
                          String rollbackReason, String cancelReason, boolean deleting, String by) {
    }

    /** El resultado de una reconciliación. */
    public sealed interface Step {

        /** Dar esta orden. @param key clave de idempotencia, o {@code null} si la orden ya es idempotente. */
        record Order(RolloutOrder order, String key) implements Step {
        }

        /** Nada que hacer ahora; puede cambiar (el coordinador anuncia, los consumidores confirman…). */
        record Wait(String why) implements Step {
        }

        /** Nada que hacer nunca más con este recurso. */
        record Done(String why) implements Step {
        }

        /** Un ack que ya consta en Kafka: su evaluación. */
        record Recorded(AckOutcome outcome) implements Step {
        }
    }

    /**
     * @param requestKey clave de la petición (el {@code creationTimestamp} del recurso): da el {@code rolloutId}
     * @param changeKey  clave de los cambios del {@code spec} (uid y generación): la ampliación
     * @param observed   participantes calculados con el lineage, solo si {@code auto} y hay que pedir el rollout
     */
    public static Step forRollout(Desired d, Optional<RolloutState> state, String requestKey, String changeKey,
                                  Supplier<List<String>> observed) {
        if (state.isEmpty()) {
            if (d.deleting()) {
                return new Step.Done("borrado antes de que el rollout llegara a pedirse");
            }
            if (d.cancelReason() != null) {
                return new Step.Done("cancelado antes de pedirse: no hay nada que cancelar");
            }
            return new Step.Order(new RolloutOrder.Request(d.subject(), d.releaseDate(), d.owner(), d.reason(),
                    d.participants(), d.auto() ? observed.get() : List.of(), d.contacts(), d.by()), requestKey);
        }
        RolloutState s = state.get();
        String id = s.rolloutId();
        if (s.terminal()) {
            return new Step.Done("rollout " + s.status());
        }
        if (d.deleting() || d.cancelReason() != null) {
            if (s.status() == Status.RELEASED) {
                return new Step.Wait("ya se liberó: no se cancela, se completa o se revierte (rollback)");
            }
            String why = d.deleting() ? "recurso SchemaRollout borrado en Kubernetes" : d.cancelReason();
            return new Step.Order(new RolloutOrder.Cancel(id, why, d.by()), null);
        }
        if (d.rollbackReason() != null && s.status() == Status.RELEASED) {
            return new Step.Order(new RolloutOrder.Rollback(id, d.rollbackReason(), d.by()), null);
        }
        if (d.releaseDate().isAfter(s.releaseDate()) && (s.status() == Status.APPROVED
                || s.status() == Status.AWAITING_CONSUMERS || s.status() == Status.OVERDUE)) {
            String why = d.extensionReason() != null ? d.extensionReason() : "nueva fecha en el recurso";
            return new Step.Order(new RolloutOrder.Extend(id, d.releaseDate(), why, d.by()), changeKey);
        }
        if (d.released() && s.status() == Status.READY) {
            return new Step.Order(new RolloutOrder.Released(id, d.by()), null);
        }
        if (d.releaseDate().isBefore(s.releaseDate())) {
            return new Step.Wait("la fecha solo se amplía: sigue siendo " + s.releaseDate());
        }
        return new Step.Wait(waiting(s));
    }

    /**
     * Un {@code SchemaRolloutAck}.
     *
     * @param evaluatedId el {@code eventId} que tendría la evaluación de este ack con su clave: si ya consta, está hecho
     */
    public static Step forAck(Optional<RolloutState> state, RolloutOrder.Ack ack, String key, String evaluatedId) {
        if (state.isEmpty()) {
            return new Step.Wait("el rollout aún no existe en Kafka");
        }
        RolloutState s = state.get();
        AckOutcome done = s.acks().get(evaluatedId);
        if (done != null) {
            return new Step.Recorded(done);
        }
        return switch (s.status()) {
            case REQUESTED, APPROVED -> new Step.Wait("el rollout aún no se ha anunciado (el ack se envía después)");
            case AWAITING_CONSUMERS, OVERDUE -> new Step.Order(ack, key);
            default -> new Step.Done("el rollout está en " + s.status() + ": ya no admite acks");
        };
    }

    /** Un {@code SchemaRolloutWaiver}. */
    public static Step forWaiver(Optional<RolloutState> state, RolloutOrder.Waive waive, String key) {
        if (state.isEmpty()) {
            return new Step.Wait("el rollout aún no existe en Kafka");
        }
        RolloutState s = state.get();
        if (s.participants().get(waive.participant()) == ParticipantStatus.WAIVED) {
            return new Step.Done("dispensa aplicada");
        }
        return switch (s.status()) {
            case REQUESTED, APPROVED -> new Step.Wait("el rollout aún no se ha anunciado");
            case AWAITING_CONSUMERS, OVERDUE -> new Step.Order(waive, key);
            default -> new Step.Done("el rollout está en " + s.status() + ": ya no admite dispensas");
        };
    }

    private static String waiting(RolloutState s) {
        return switch (s.status()) {
            case REQUESTED -> "pendiente de aprobación";
            case APPROVED -> "esperando a que se registre el cambio en el SR (el coordinador lo anunciará)";
            case AWAITING_CONSUMERS, OVERDUE -> "esperando a los consumidores: " + s.pending();
            case READY -> "listo: el productor puede liberar (spec.released: true, o lo detecta el wire)";
            case RELEASED -> "liberado: en monitorización";
            default -> s.status().name();
        };
    }
}
