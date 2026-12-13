-- Layout and privileges of one payments database (spec §7.3, §8.1, invariant I9).
--
-- Run with psql, connected to the target database, by its owner who can SET ROLE migrator:
-- the administrator from tools/init-db.sh for `payments`, or the test role for the isolated
-- databases the integration tests create. The cluster roles must already exist.
--
--   migrator         owns schema `app` and every table in it; runs Alembic (DDL)
--   payments_api     SELECT, INSERT on application tables
--   payments_worker  SELECT, INSERT, UPDATE on application tables
--   nobody           DELETE, TRUNCATE, REFERENCES, TRIGGER, DDL (runtime roles)
--
-- Tables are created by migrator later, so their grants come from ALTER DEFAULT PRIVILEGES.
-- `alembic_version` is created here, before those defaults: runtime roles may only read it
-- (/health/ready), never write it.

\set ON_ERROR_STOP on
SELECT current_database() AS dbname \gset

-- Nothing for PUBLIC: no CONNECT, no TEMP, no objects in `public`.
REVOKE ALL ON DATABASE :"dbname" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"dbname" TO migrator, payments_api, payments_worker;
REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA app AUTHORIZATION migrator;

SET ROLE migrator;

REVOKE ALL ON SCHEMA app FROM PUBLIC;
GRANT USAGE ON SCHEMA app TO payments_api, payments_worker;

-- Alembic's own layout, so `alembic upgrade` finds and reuses it (search_path is `app`).
CREATE TABLE app.alembic_version (
    version_num varchar(32) NOT NULL,
    CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num)
);
REVOKE ALL ON TABLE app.alembic_version FROM PUBLIC;
GRANT SELECT ON TABLE app.alembic_version TO payments_api, payments_worker;

ALTER DEFAULT PRIVILEGES FOR ROLE migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE migrator IN SCHEMA app
    GRANT SELECT, INSERT, UPDATE ON TABLES TO payments_worker;
ALTER DEFAULT PRIVILEGES FOR ROLE migrator IN SCHEMA app
    GRANT SELECT, INSERT ON TABLES TO payments_api;

RESET ROLE;
