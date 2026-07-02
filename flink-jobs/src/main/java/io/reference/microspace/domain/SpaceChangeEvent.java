package io.reference.microspace.domain;

import java.time.Instant;
import java.util.Objects;

public record SpaceChangeEvent(
        int clubNbr,
        int itemNbr,
        String fixtureId,
        String planogramId,
        String changeType,
        int shelfPosition,
        int facings,
        Instant changedAt) {

    public SpaceChangeEvent {
        Objects.requireNonNull(fixtureId, "fixtureId");
        Objects.requireNonNull(planogramId, "planogramId");
        Objects.requireNonNull(changeType, "changeType");
        Objects.requireNonNull(changedAt, "changedAt");
    }
}
