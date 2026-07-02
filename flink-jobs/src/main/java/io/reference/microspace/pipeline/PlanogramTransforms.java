package io.reference.microspace.pipeline;

import io.reference.microspace.domain.FixturePlacement;
import io.reference.microspace.domain.SpaceChangeEvent;

import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.Map;

public final class PlanogramTransforms {

    private static final DateTimeFormatter DATE = DateTimeFormatter.ISO_LOCAL_DATE;

    private PlanogramTransforms() {
    }

    public static FixturePlacement fromStagingRow(Map<String, String> row) {
        return new FixturePlacement(
                Integer.parseInt(required(row, "club_nbr")),
                required(row, "planogram_id"),
                required(row, "fixture_id"),
                Integer.parseInt(required(row, "item_nbr")),
                Integer.parseInt(required(row, "shelf_position")),
                Integer.parseInt(required(row, "facings")),
                row.getOrDefault("segment", ""),
                LocalDate.parse(required(row, "effective_date"), DATE),
                Instant.now());
    }

    public static SpaceChangeEvent fromChangeRow(Map<String, String> row) {
        return new SpaceChangeEvent(
                Integer.parseInt(required(row, "club_nbr")),
                Integer.parseInt(required(row, "item_nbr")),
                required(row, "fixture_id"),
                required(row, "planogram_id"),
                required(row, "change_type").toUpperCase(Locale.ROOT),
                Integer.parseInt(row.getOrDefault("shelf_position", "0")),
                Integer.parseInt(row.getOrDefault("facings", "0")),
                Instant.parse(required(row, "changed_at")));
    }

    public static String validationError(Map<String, String> row) {
        try {
            fromStagingRow(row);
            return null;
        } catch (RuntimeException exception) {
            return exception.getMessage();
        }
    }

    private static String required(Map<String, String> row, String key) {
        String value = row.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("missing field: " + key);
        }
        return value.trim();
    }
}
