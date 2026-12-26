SELECT to_regclass('app.river_job') IS NOT NULL
AND to_regclass('app.mail_deliveries') IS NULL
AND has_sequence_privilege('invitations_app', 'app.river_job_id_seq', 'USAGE')
AND has_sequence_privilege('invitations_worker', 'app.river_job_id_seq', 'USAGE')
AND has_table_privilege('invitations_app', 'app.river_job', 'SELECT')
AND has_column_privilege('invitations_app', 'app.river_job', 'args', 'INSERT')
AND NOT has_table_privilege('invitations_app', 'app.river_job', 'DELETE,TRUNCATE')
AND has_table_privilege('invitations_worker', 'app.river_job', 'SELECT')
AND has_table_privilege('invitations_worker', 'app.river_job', 'DELETE')
AND has_table_privilege('invitations_worker', 'app.river_queue', 'SELECT')
AND has_table_privilege('invitations_worker', 'app.river_queue', 'INSERT')
AND has_table_privilege('invitations_worker', 'app.river_queue', 'DELETE')
AND has_table_privilege('invitations_worker', 'app.river_leader', 'SELECT')
AND has_table_privilege('invitations_worker', 'app.river_leader', 'DELETE');
