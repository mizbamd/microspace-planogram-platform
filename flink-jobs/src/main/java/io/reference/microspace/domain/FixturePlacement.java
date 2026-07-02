package io.reference.microspace.domain;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

public record FixturePlacement(
        int clubNbr,
        String planogramId,
        String fixtureId,
        int itemNbr,
        int shelfPosition,
        int facings,
        String segment,
        LocalDate effectiveDate,
        Instant lastUpdated) {

    public FixturePlacement {
        Objects.requireNonNull(planogramId, "planogramId");
        Objects.requireNonNull(fixtureId, "fixtureId");
        if (clubNbr < 1 || clubNbr > 9999) {
            throw new IllegalArgumentException("clubNbr must be 1..9999");
        }
        if (itemNbr < 1) {
            throw new IllegalArgumentException("itemNbr must be positive");
        }
    }
}
