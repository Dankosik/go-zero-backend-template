SELECT EXISTS (
    SELECT FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.note'::regclass
      AND attname = 'subtitle' AND atttypid = 'text'::regtype
      AND NOT attnotnull AND NOT attisdropped
)
AND has_column_privilege('notes_app', 'app.note', 'space_id', 'SELECT')
AND has_column_privilege('notes_app', 'app.note', 'id', 'SELECT')
AND has_column_privilege('notes_app', 'app.note', 'title', 'SELECT')
AND has_column_privilege('notes_app', 'app.note', 'revision', 'SELECT')
AND has_column_privilege('notes_app', 'app.note', 'subtitle', 'SELECT')
AND has_column_privilege('notes_app', 'app.note', 'title', 'UPDATE')
AND has_column_privilege('notes_app', 'app.note', 'revision', 'UPDATE')
AND NOT has_column_privilege('notes_app', 'app.note', 'subtitle', 'UPDATE')
AND NOT has_table_privilege('notes_app', 'app.note', 'INSERT,DELETE,TRUNCATE,MAINTAIN')
AND has_table_privilege('notes_app', 'app.edit', 'INSERT')
AND has_table_privilege('notes_app', 'app.edit', 'SELECT')
AND NOT has_table_privilege('notes_app', 'app.edit', 'UPDATE,DELETE,TRUNCATE,MAINTAIN')
AND (SELECT count(*) = 2 FROM pg_catalog.pg_constraint
     WHERE conrelid IN ('app.note'::regclass, 'app.edit'::regclass)
       AND contype = 'p' AND convalidated);
