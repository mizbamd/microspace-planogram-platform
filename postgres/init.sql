-- Staging + quarantine for vendor planogram files (Airflow validate DAG)
CREATE DATABASE airflow;
CREATE TABLE IF NOT EXISTS planogram_staging (
    id SERIAL PRIMARY KEY,
    club_nbr INT NOT NULL,
    planogram_id TEXT NOT NULL,
    fixture_id TEXT NOT NULL,
    item_nbr INT NOT NULL,
    shelf_position INT NOT NULL,
    facings INT NOT NULL,
    segment TEXT,
    effective_date DATE NOT NULL,
    source_file TEXT,
    loaded_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (club_nbr, planogram_id, fixture_id, item_nbr)
);

CREATE TABLE IF NOT EXISTS planogram_quarantine (
    id SERIAL PRIMARY KEY,
    raw_line TEXT,
    reason TEXT NOT NULL,
    source_file TEXT,
    loaded_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS space_change_staging (
    id SERIAL PRIMARY KEY,
    club_nbr INT NOT NULL,
    item_nbr INT NOT NULL,
    fixture_id TEXT NOT NULL,
    planogram_id TEXT NOT NULL,
    change_type TEXT NOT NULL,
    shelf_position INT,
    facings INT,
    changed_at TIMESTAMPTZ NOT NULL,
    source_file TEXT,
    loaded_at TIMESTAMPTZ DEFAULT NOW()
);
