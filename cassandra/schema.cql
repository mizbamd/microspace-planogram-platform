CREATE KEYSPACE IF NOT EXISTS microspace
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE microspace;

-- Query: all items on a planogram at a club
CREATE TABLE IF NOT EXISTS fixture_placement_by_club (
    club_nbr int,
    planogram_id text,
    fixture_id text,
    item_nbr int,
    shelf_position int,
    facings int,
    segment text,
    effective_date date,
    last_updated timestamp,
    PRIMARY KEY ((club_nbr, planogram_id), fixture_id, item_nbr)
);

-- Query: where does an item sit in a club?
CREATE TABLE IF NOT EXISTS item_placement_by_club_item (
    club_nbr int,
    item_nbr int,
    fixture_id text,
    planogram_id text,
    shelf_position int,
    facings int,
    effective_date date,
    last_updated timestamp,
    PRIMARY KEY ((club_nbr, item_nbr), fixture_id)
);

-- TWCS history: placement changes over time
CREATE TABLE IF NOT EXISTS space_change_history (
    club_nbr int,
    item_nbr int,
    changed_at timestamp,
    change_id timeuuid,
    fixture_id text,
    planogram_id text,
    change_type text,
    shelf_position int,
    facings int,
    PRIMARY KEY ((club_nbr, item_nbr), changed_at, change_id)
) WITH CLUSTERING ORDER BY (changed_at DESC)
  AND compaction = {
    'class': 'TimeWindowCompactionStrategy',
    'compaction_window_unit': 'DAYS',
    'compaction_window_size': 7
  };
