\set ON_ERROR_STOP on
SELECT :'owner' ~ '^[a-z][a-z0-9]{0,30}$' AS valid_owner,
       :'owner' || '_app' AS app_role, :'owner' || '_migrator' AS migrator_role \gset
\if :valid_owner
\else
    \echo Invalid service owner
    \quit 2
\endif

CREATE ROLE :"app_role" LOGIN;
CREATE ROLE :"migrator_role" LOGIN;
CREATE DATABASE :"owner" ALLOW_CONNECTIONS false;
REVOKE ALL ON DATABASE :"owner" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"owner" TO :"migrator_role";
ALTER DATABASE :"owner" ALLOW_CONNECTIONS true;
\connect :owner
BEGIN;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app;
CREATE SCHEMA migrations;
REVOKE ALL ON SCHEMA app, migrations FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA app, migrations TO :"migrator_role";
GRANT USAGE ON SCHEMA app TO :"app_role";
ALTER ROLE :"app_role" IN DATABASE :"owner" SET search_path = app, pg_temp;
ALTER ROLE :"migrator_role" IN DATABASE :"owner" SET search_path = app, pg_temp;
ALTER DEFAULT PRIVILEGES FOR ROLE :"migrator_role" REVOKE EXECUTE ON ROUTINES FROM PUBLIC;
COMMIT;
