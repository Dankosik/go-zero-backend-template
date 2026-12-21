GRANT SELECT ON employees TO :"app_role";
GRANT INSERT ON confirmations TO :"app_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON identity_attempts, identity_sessions TO :"app_role";
