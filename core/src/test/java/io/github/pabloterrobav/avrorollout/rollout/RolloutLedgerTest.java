package io.github.pabloterrobav.avrorollout.rollout;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.Optional;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutCoverage.Completed;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutLedger;
import org.junit.jupiter.api.Test;
import platform.schemaecosystem.v1.rolloutevents.RolloutAnnounced;
import platform.schemaecosystem.v1.rolloutevents.RolloutApproved;
import platform.schemaecosystem.v1.rolloutevents.RolloutCancelled;
import platform.schemaecosystem.v1.rolloutevents.RolloutCompleted;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;
import platform.schemaecosystem.v1.rolloutevents.RolloutRolledBack;

/** La base de los lectores (docs/diario/08 §8.4): el último rollout COMPLETED antes de un instante. */
class RolloutLedgerTest {

    private static final String SUBJECT = "bss.customers.contact.v1-value";
    private static final RolloutEvents EV = new RolloutEvents("bss", "test");

    private static Instant t(long seconds) {
        return Instant.ofEpochSecond(seconds);
    }

    private static RolloutEvent approved(String id, Instant at) {
        return EV.event(id, SUBJECT, RolloutEventType.ROLLOUT_APPROVED, "", null, at,
                b -> b.setRolloutApproved(RolloutApproved.newBuilder().setApprovedBy("ana").build()));
    }

    private static RolloutEvent announced(String id, int version, Instant at) {
        return EV.event(id, SUBJECT, RolloutEventType.ROLLOUT_ANNOUNCED, "", null, at,
                b -> b.setRolloutAnnounced(RolloutAnnounced.newBuilder().setVersion(version)
                        .setAssessmentEventId("a").build()));
    }

    private static RolloutEvent completed(String id, int version, Instant at) {
        return EV.event(id, SUBJECT, RolloutEventType.ROLLOUT_COMPLETED, "", null, at,
                b -> b.setRolloutCompleted(RolloutCompleted.newBuilder().setVersion(version)
                        .setCompletedBy("monitoring").build()));
    }

    /** Un rollout entero que anuncia {@code version} y acaba en COMPLETED en {@code end}. */
    private static void completedRollout(RolloutLedger l, String id, int version, long start, long end) {
        l.apply(approved(id, t(start)));
        l.apply(announced(id, version, t(start + 1)));
        l.apply(completed(id, version, t(end)));
    }

    @Test
    void sinRolloutsCompletadosNoHayBase() {
        var l = new RolloutLedger();
        l.apply(approved("r1", t(10)));
        l.apply(announced("r1", 2, t(11)));
        assertEquals(Optional.empty(), l.lastCompleted(SUBJECT, t(100)), "abierto: aún puede revertirse");
    }

    @Test
    void unRolloutCompletadoMueveLaBaseDesdeQueSeCompleta() {
        var l = new RolloutLedger();
        completedRollout(l, "r1", 2, 10, 50);
        assertEquals(Optional.empty(), l.lastCompleted(SUBJECT, t(49)));
        assertEquals(Optional.of(new Completed("r1", 2)), l.lastCompleted(SUBJECT, t(50)), "en el mismo instante");
        assertEquals(Optional.of(new Completed("r1", 2)), l.lastCompleted(SUBJECT, t(5000)));
        assertEquals(Optional.empty(), l.lastCompleted("otro-value", t(5000)));
    }

    @Test
    void revertidoOCanceladoNoMuevenLaBase() {
        var l = new RolloutLedger();
        l.apply(approved("r1", t(10)));
        l.apply(announced("r1", 2, t(11)));
        l.apply(EV.event("r1", SUBJECT, RolloutEventType.ROLLOUT_ROLLED_BACK, "", null, t(50),
                b -> b.setRolloutRolledBack(RolloutRolledBack.newBuilder().setVersion(2).setRolledBackBy("ana")
                        .setReason("lag").build())));
        l.apply(approved("r2", t(60)));
        l.apply(EV.event("r2", SUBJECT, RolloutEventType.ROLLOUT_CANCELLED, "", null, t(70),
                b -> b.setRolloutCancelled(RolloutCancelled.newBuilder().setCancelledBy("ana").setReason("x").build())));
        assertEquals(Optional.empty(), l.lastCompleted(SUBJECT, t(100)));
    }

    @Test
    void laBaseSoloSubeConCadaRolloutCompletado() {
        var l = new RolloutLedger();
        completedRollout(l, "r1", 2, 10, 50);
        completedRollout(l, "r2", 5, 100, 150);
        assertEquals(Optional.of(new Completed("r1", 2)), l.lastCompleted(SUBJECT, t(120)));
        assertEquals(Optional.of(new Completed("r2", 5)), l.lastCompleted(SUBJECT, t(150)));
    }

    @Test
    void unCompletedQueLlegaAntesQueLaAprobacionTambienCuenta() {
        var l = new RolloutLedger();
        l.apply(completed("r1", 3, t(50)));
        l.apply(approved("r1", t(10)));
        assertEquals(Optional.of(new Completed("r1", 3)), l.lastCompleted(SUBJECT, t(60)));
    }
}
