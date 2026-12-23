SELECT to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
AND has_table_privilege('booking_worker', 'app.booking_mail_source', 'SELECT')
AND NOT has_any_column_privilege('booking_worker', 'app.booking_mail_source', 'INSERT,UPDATE')
AND NOT has_table_privilege('booking_worker', 'app.booking_mail_source', 'DELETE')
AND NOT has_any_column_privilege('booking_worker', 'app.customers', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('booking_worker', 'app.office_staff', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('booking_worker', 'app.reservations', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('booking_worker', 'app.booking_contacts', 'SELECT,INSERT,UPDATE')
