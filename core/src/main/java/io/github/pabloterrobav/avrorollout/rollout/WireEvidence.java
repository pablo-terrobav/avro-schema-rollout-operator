package io.github.pabloterrobav.avrorollout.rollout;

import java.time.Instant;
import java.util.Optional;

/** Lo que el coordinador necesita saber del wire: cuándo se vio por primera vez una versión del subject. */
public interface WireEvidence {

    Optional<Instant> firstSeen(String subjectName, int version);

    WireEvidence NONE = (subject, version) -> Optional.empty();
}
