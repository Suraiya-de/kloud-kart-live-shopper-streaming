-- =====================================================================
-- 03_roles.sql  -  read-only access for the analyst
-- =====================================================================
-- WHAT IT IS FOR
--   Creates a role (a named set of permissions) that can read the live data
--   but cannot change it.
-- WHEN IT RUNS, AND BY WHAT
--   Run by:  .\kk.ps1 db-init, after the tables (01) and views (02) exist.
--   Safe to run again.
-- WHAT IT PRODUCES
--   A role called analyst_read with SELECT (read) permission on every table
--   and view in the "live" schema, now and in the future.
-- NOTE FOR THE REVIEWER
--   The role cannot log in (NOLOGIN) so no password is stored in this repo.
--   A database administrator gives a real person's login access by making
--   that login a member of analyst_read.

-- Read-only access for the analyst. NOLOGIN: a person's login role is granted
-- membership by the DBA, so no password for it is ever written in this repo.
-- DO $$ ... $$ runs a small block of procedural code. Here it checks whether
-- the role already exists (pg_roles lists all roles) and creates it only if
-- not. CREATE ROLE has no "IF NOT EXISTS" option, hence this check.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyst_read') THEN
        CREATE ROLE analyst_read NOLOGIN;
    END IF;
END
$$;

-- USAGE on the schema lets the role "see inside" the live schema.
GRANT USAGE ON SCHEMA live TO analyst_read;
-- SELECT lets it read every existing table and view in that schema.
GRANT SELECT ON ALL TABLES IN SCHEMA live TO analyst_read;
-- DEFAULT PRIVILEGES: the same read permission is given automatically to
-- tables created later, so new tables do not need another GRANT.
ALTER DEFAULT PRIVILEGES IN SCHEMA live GRANT SELECT ON TABLES TO analyst_read;
