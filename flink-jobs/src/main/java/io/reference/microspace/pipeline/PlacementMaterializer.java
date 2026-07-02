package io.reference.microspace.pipeline;

import io.reference.microspace.domain.FixturePlacement;

import java.util.ArrayList;
import java.util.List;

public final class PlacementMaterializer {

    private PlacementMaterializer() {
    }

    public record ServingRows(
            FixturePlacement primary,
            FixturePlacement reverseLookup) {
    }

    public static ServingRows materialize(FixturePlacement placement) {
        return new ServingRows(placement, placement);
    }

    public static List<FixturePlacement> dedupeByKey(List<FixturePlacement> placements) {
        List<FixturePlacement> result = new ArrayList<>();
        for (FixturePlacement placement : placements) {
            boolean duplicate = result.stream().anyMatch(existing ->
                    existing.clubNbr() == placement.clubNbr()
                            && existing.planogramId().equals(placement.planogramId())
                            && existing.fixtureId().equals(placement.fixtureId())
                            && existing.itemNbr() == placement.itemNbr());
            if (!duplicate) {
                result.add(placement);
            }
        }
        return result;
    }
}
