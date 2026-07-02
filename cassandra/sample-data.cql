USE microspace;

INSERT INTO fixture_placement_by_club (club_nbr, planogram_id, fixture_id, item_nbr, shelf_position, facings, segment, effective_date, last_updated)
VALUES (1234, 'PG-DAIRY-01', 'FX-A1', 10001, 1, 4, 'COLD-DAIRY', '2026-06-01', toTimestamp(now()));
INSERT INTO fixture_placement_by_club (club_nbr, planogram_id, fixture_id, item_nbr, shelf_position, facings, segment, effective_date, last_updated)
VALUES (1234, 'PG-DAIRY-01', 'FX-A2', 10002, 2, 3, 'COLD-DAIRY', '2026-06-01', toTimestamp(now()));
INSERT INTO item_placement_by_club_item (club_nbr, item_nbr, fixture_id, planogram_id, shelf_position, facings, effective_date, last_updated)
VALUES (1234, 10001, 'FX-A1', 'PG-DAIRY-01', 1, 4, '2026-06-01', toTimestamp(now()));
