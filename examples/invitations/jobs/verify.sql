SELECT to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
AND to_regclass('app.outbox_publication') IS NULL
AND has_any_column_privilege('invitations_app', 'app.mail_deliveries', 'INSERT')
AND NOT has_table_privilege('invitations_app', 'app.mail_deliveries', 'SELECT,DELETE,TRUNCATE')
AND NOT has_any_column_privilege('invitations_app', 'app.mail_deliveries', 'UPDATE')
AND has_table_privilege('invitations_worker', 'app.mail_deliveries', 'SELECT')
AND has_any_column_privilege('invitations_worker', 'app.mail_deliveries', 'UPDATE')
AND NOT has_table_privilege('invitations_worker', 'app.mail_deliveries', 'DELETE,TRUNCATE')
AND has_table_privilege('invitations_worker', 'app.invitation_mail_source', 'SELECT')
AND NOT has_any_column_privilege('invitations_worker', 'app.invitations', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('invitations_worker', 'app.invitation_mail_source', 'INSERT,UPDATE')
AND NOT has_table_privilege('invitations_worker', 'app.invitation_mail_source', 'DELETE')
