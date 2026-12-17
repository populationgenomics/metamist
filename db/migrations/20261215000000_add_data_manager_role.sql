-- migrate:up

SET search_path TO main;

-- PostgreSQL 12+: ADD VALUE inside a transaction is allowed as long as the
-- new value is not referenced elsewhere in the same transaction.
ALTER TYPE main.project_member_role ADD VALUE 'data_manager' AFTER 'writer';

-- migrate:down

SET search_path TO main;

-- PostgreSQL does not support removing a value from an enum type.
-- Reversing this migration requires recreating the type: rename the current
-- type aside, create a new one without 'data_manager', update every column
-- that references it to the new type, then drop the renamed type. If any
-- project_member row still uses 'data_manager', fail loudly instead of
-- silently deleting live access grants -- the operator must reassign or
-- remove those rows explicitly before re-running the rollback.

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM main.project_member WHERE role::text = 'data_manager') THEN
        RAISE EXCEPTION 'Cannot roll back: project_member has rows with role=data_manager. Reassign or delete them first.';
    END IF;
    IF EXISTS (SELECT 1 FROM history.project_member_history WHERE role::text = 'data_manager') THEN
        RAISE EXCEPTION 'Cannot roll back: project_member_history has rows with role=data_manager. Reassign or delete them first.';
    END IF;
END $$;

ALTER TYPE main.project_member_role RENAME TO project_member_role_old;

CREATE TYPE main.project_member_role AS ENUM (
    'reader', 'writer', 'contributor', 'project_admin', 'project_member_admin'
);

ALTER TABLE main.project_member
    ALTER COLUMN role TYPE main.project_member_role
    USING role::text::main.project_member_role;
ALTER TABLE history.project_member_history
    ALTER COLUMN role TYPE main.project_member_role
    USING role::text::main.project_member_role;

DROP TYPE main.project_member_role_old;
