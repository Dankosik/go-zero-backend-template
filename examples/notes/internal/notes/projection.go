package notes

import "github.com/jackc/pgx/v5"

const (
	projection      = "title, revision"
	projectionTypes = `pg_typeof((NULL::app.note).title) = 'text'::regtype
	AND pg_typeof((NULL::app.note).revision) = 'bigint'::regtype`
)

type Note struct {
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

func (n *Note) scan(row pgx.Row) error {
	return row.Scan(&n.Title, &n.Revision)
}
