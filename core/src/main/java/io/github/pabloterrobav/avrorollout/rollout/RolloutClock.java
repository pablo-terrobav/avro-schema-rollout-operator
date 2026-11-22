package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutProjection;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState;
import io.github.pabloterrobav.avrorollout.rollout.model.RolloutState.Status;
import platform.schemaecosystem.v1.rolloutevents.RolloutEvent;
import platform.schemaecosystem.v1.rolloutevents.RolloutEventType;
import platform.schemaecosystem.v1.rolloutevents.RolloutOverdue;

/** Lo que solo depende de la hora: un rollout que llega a su fecha D sin estar listo vence. */
public final class RolloutClock {

    private final RolloutProjection projection;
    private final RolloutEvents events;

    public RolloutClock(RolloutProjection projection, RolloutEvents events) {
        this.projection = projection;
        this.events = events;
    }

    /** Pasa a OVERDUE los rollouts que llegan a D sin estar listos (una vez por fecha). */
    public List<RolloutEvent> tick(Instant now) {
        List<RolloutEvent> out = new ArrayList<>();
        for (RolloutState s : projection.all()) {
            if (s.status() == Status.AWAITING_CONSUMERS && !now.isBefore(s.releaseDate())) {
                List<String> pending = s.pending();
                out.addAll(projection.applyAll(List.of(events.event(s.rolloutId(), s.subjectName(),
                        RolloutEventType.ROLLOUT_OVERDUE, String.valueOf(s.releaseDate().toEpochMilli()), null, now,
                        b -> b.setRolloutOverdue(RolloutOverdue.newBuilder().setReleaseDate(s.releaseDate())
                                .setPending(pending).build())))));
            }
        }
        return out;
    }
}
