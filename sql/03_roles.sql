-- Read-only access for the analyst. NOLOGIN: a person's login role is granted
-- membership by the DBA, so no password for it is ever written in this repo.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyst_read') THEN
        CREATE ROLE analyst_read NOLOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA live TO analyst_read;
GRANT SELECT ON ALL TABLES IN SCHEMA live TO analyst_read;
ALTER DEFAULT PRIVILEGES IN SCHEMA live GRANT SELECT ON TABLES TO analyst_read;
