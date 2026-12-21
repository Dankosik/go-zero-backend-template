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
AND NOT has_column_privilege('notes_app', 'app.note', 'space_id', 'UPDATE')
AND NOT has_column_privilege('notes_app', 'app.note', 'id', 'UPDATE')
AND NOT has_column_privilege('notes_app', 'app.note', 'subtitle', 'UPDATE')
AND NOT has_any_column_privilege('notes_app', 'app.note', 'INSERT,REFERENCES')
AND NOT has_table_privilege('notes_app', 'app.note', 'INSERT,DELETE,TRUNCATE,MAINTAIN')
AND has_table_privilege('notes_app', 'app.edit', 'INSERT')
AND has_table_privilege('notes_app', 'app.edit', 'SELECT')
AND NOT EXISTS (SELECT space_id, actor, op, note_id, expected, title FROM app.edit WHERE false)
AND NOT has_any_column_privilege('notes_app', 'app.edit', 'UPDATE,REFERENCES')
AND NOT has_table_privilege('notes_app', 'app.edit', 'UPDATE,DELETE,TRUNCATE,MAINTAIN')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.note'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (space_id, id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.edit'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (space_id, actor, op)');
