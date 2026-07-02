package io.reference.microspace.pipeline;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class PlanogramTransformsTest {

    @Test
    void parsesValidStagingRow() {
        var placement = PlanogramTransforms.fromStagingRow(Map.of(
                "club_nbr", "1234",
                "planogram_id", "PG-DAIRY-01",
                "fixture_id", "FX-A1",
                "item_nbr", "10001",
                "shelf_position", "1",
                "facings", "4",
                "segment", "COLD-DAIRY",
                "effective_date", "2026-06-01"));
        assertEquals(1234, placement.clubNbr());
        assertEquals("PG-DAIRY-01", placement.planogramId());
    }

    @Test
    void validationErrorOnMissingFixture() {
        String error = PlanogramTransforms.validationError(Map.of(
                "club_nbr", "1234",
                "planogram_id", "PG-DAIRY-01",
                "item_nbr", "10001",
                "shelf_position", "1",
                "facings", "4",
                "effective_date", "2026-06-01"));
        assertEquals("missing field: fixture_id", error);
    }

    @Test
    void dedupesPlacements() {
        var first = PlanogramTransforms.fromStagingRow(sampleRow("FX-A1"));
        var duplicate = PlanogramTransforms.fromStagingRow(sampleRow("FX-A1"));
        var unique = PlacementMaterializer.dedupeByKey(List.of(first, duplicate, first));
        assertEquals(1, unique.size());
    }

    private static Map<String, String> sampleRow(String fixture) {
        return Map.of(
                "club_nbr", "1234",
                "planogram_id", "PG-DAIRY-01",
                "fixture_id", fixture,
                "item_nbr", "10001",
                "shelf_position", "1",
                "facings", "4",
                "segment", "COLD-DAIRY",
                "effective_date", "2026-06-01");
    }
}
