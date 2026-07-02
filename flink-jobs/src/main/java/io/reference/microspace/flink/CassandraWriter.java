package io.reference.microspace.flink;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.Session;
import io.reference.microspace.domain.FixturePlacement;
import io.reference.microspace.domain.SpaceChangeEvent;

import java.util.UUID;

final class CassandraWriter {

    private CassandraWriter() {
    }

    static void writePlacement(String host, int port, FixturePlacement placement) {
        try (Cluster cluster = Cluster.builder().addContactPoint(host).withPort(port).build();
             Session session = cluster.connect("microspace")) {
            session.execute("""
                    INSERT INTO fixture_placement_by_club
                    (club_nbr, planogram_id, fixture_id, item_nbr, shelf_position, facings, segment, effective_date, last_updated)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    placement.clubNbr(),
                    placement.planogramId(),
                    placement.fixtureId(),
                    placement.itemNbr(),
                    placement.shelfPosition(),
                    placement.facings(),
                    placement.segment(),
                    java.sql.Date.valueOf(placement.effectiveDate()),
                    java.util.Date.from(placement.lastUpdated()));

            session.execute("""
                    INSERT INTO item_placement_by_club_item
                    (club_nbr, item_nbr, fixture_id, planogram_id, shelf_position, facings, effective_date, last_updated)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    placement.clubNbr(),
                    placement.itemNbr(),
                    placement.fixtureId(),
                    placement.planogramId(),
                    placement.shelfPosition(),
                    placement.facings(),
                    java.sql.Date.valueOf(placement.effectiveDate()),
                    java.util.Date.from(placement.lastUpdated()));
        }
    }

    static void writeChange(String host, int port, SpaceChangeEvent event) {
        try (Cluster cluster = Cluster.builder().addContactPoint(host).withPort(port).build();
             Session session = cluster.connect("microspace")) {
            session.execute("""
                    INSERT INTO space_change_history
                    (club_nbr, item_nbr, changed_at, change_id, fixture_id, planogram_id, change_type, shelf_position, facings)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    event.clubNbr(),
                    event.itemNbr(),
                    java.util.Date.from(event.changedAt()),
                    UUID.randomUUID(),
                    event.fixtureId(),
                    event.planogramId(),
                    event.changeType(),
                    event.shelfPosition(),
                    event.facings());
        }
    }
}
