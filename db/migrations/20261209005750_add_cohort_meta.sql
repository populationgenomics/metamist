-- migrate:up

SET search_path TO main;

-- Default matches the other meta columns, existing rows are filled with '{}'
ALTER TABLE main.cohort ADD COLUMN meta jsonb NOT NULL DEFAULT '{}'::jsonb;

-- Backfill history rows with '{}' values for meta so that history is consistent
-- with the main table, then drop the default for consistency with other history tables
ALTER TABLE history.cohort_history
    ADD COLUMN meta jsonb CONSTRAINT cohort_meta_not_null NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE history.cohort_history ALTER COLUMN meta DROP DEFAULT;

-- migrate:down

SET search_path TO main;

ALTER TABLE history.cohort_history DROP COLUMN meta;
ALTER TABLE main.cohort DROP COLUMN meta;
