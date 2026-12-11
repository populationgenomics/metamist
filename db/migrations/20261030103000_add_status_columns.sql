-- migrate:up

SET search_path TO main;

CREATE TYPE participant_status AS ENUM ('active', 'archived', 'on_hold', 'quarantined', 'deleted');
CREATE TYPE sample_status AS ENUM ('active', 'archived', 'on_hold', 'quarantined', 'deleted');
CREATE TYPE sequencing_group_status AS ENUM ('active', 'archived', 'on_hold', 'quarantined', 'deleted');
CREATE TYPE family_status AS ENUM ('active', 'archived', 'on_hold', 'quarantined', 'deleted');
CREATE TYPE assay_status AS ENUM ('active', 'archived', 'on_hold', 'quarantined', 'deleted');

ALTER TABLE participant ADD COLUMN status participant_status NOT NULL DEFAULT 'active';

ALTER TABLE sample ADD COLUMN status sample_status;
ALTER TABLE sample DISABLE TRIGGER versioning_trigger;
UPDATE sample SET status = CASE WHEN active THEN 'active' ELSE 'archived' END::sample_status;
ALTER TABLE sample ENABLE TRIGGER versioning_trigger;
ALTER TABLE sample ALTER COLUMN status SET NOT NULL;

ALTER TABLE sequencing_group ADD COLUMN status sequencing_group_status;
ALTER TABLE sequencing_group DISABLE TRIGGER versioning_trigger;
UPDATE sequencing_group SET status = CASE WHEN archived THEN 'archived' ELSE 'active' END::sequencing_group_status;
ALTER TABLE sequencing_group ENABLE TRIGGER versioning_trigger;
ALTER TABLE sequencing_group ALTER COLUMN status SET NOT NULL;

ALTER TABLE family ADD COLUMN status family_status NOT NULL DEFAULT 'active';
ALTER TABLE assay ADD COLUMN status assay_status NOT NULL DEFAULT 'active';

SET search_path TO history, main;

ALTER TABLE participant_history ADD COLUMN status participant_status NOT NULL DEFAULT 'active';

ALTER TABLE sample_history ADD COLUMN status sample_status;
UPDATE sample_history SET status = CASE WHEN active THEN 'active' ELSE 'archived' END::sample_status;
ALTER TABLE sample_history ALTER COLUMN status SET NOT NULL;

ALTER TABLE sequencing_group_history ADD COLUMN status sequencing_group_status;
UPDATE sequencing_group_history SET status = CASE WHEN archived THEN 'archived' ELSE 'active' END::sequencing_group_status;
ALTER TABLE sequencing_group_history ALTER COLUMN status SET NOT NULL;

ALTER TABLE family_history ADD COLUMN status family_status NOT NULL DEFAULT 'active';
ALTER TABLE assay_history ADD COLUMN status assay_status NOT NULL DEFAULT 'active';


-- migrate:down

SET search_path TO history, main;

ALTER TABLE participant DROP COLUMN IF EXISTS status;
ALTER TABLE sample DROP COLUMN IF EXISTS status;
ALTER TABLE sequencing_group DROP COLUMN IF EXISTS status;
ALTER TABLE family DROP COLUMN IF EXISTS status;
ALTER TABLE assay DROP COLUMN IF EXISTS status;

ALTER TABLE participant_history DROP COLUMN IF EXISTS status;
ALTER TABLE sample_history DROP COLUMN IF EXISTS status;
ALTER TABLE sequencing_group_history DROP COLUMN IF EXISTS status;
ALTER TABLE family_history DROP COLUMN IF EXISTS status;
ALTER TABLE assay_history DROP COLUMN IF EXISTS status;

DROP TYPE IF EXISTS participant_status;
DROP TYPE IF EXISTS sample_status;
DROP TYPE IF EXISTS sequencing_group_status;
DROP TYPE IF EXISTS family_status;
DROP TYPE IF EXISTS assay_status;
