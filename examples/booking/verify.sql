SELECT to_regclass('app.customers') IS NOT NULL
AND to_regclass('app.office_staff') IS NOT NULL
AND to_regclass('app.reservations') IS NOT NULL
AND has_table_privilege('booking_app', 'app.customers', 'SELECT')
AND has_table_privilege('booking_app', 'app.office_staff', 'SELECT')
AND has_column_privilege('booking_app', 'app.office_staff', 'lock_anchor', 'UPDATE')
AND has_table_privilege('booking_app', 'app.reservations', 'SELECT')
AND has_table_privilege('booking_app', 'app.reservations', 'INSERT')
AND NOT has_table_privilege('booking_app', 'app.reservations', 'UPDATE,DELETE,TRUNCATE')
