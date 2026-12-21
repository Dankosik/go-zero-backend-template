package main

import "github.com/jackc/pgx/v5"

const projection = "title, revision"

type Note struct {
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

func (n *Note) scan(row pgx.Row) error {
	return row.Scan(&n.Title, &n.Revision)
}
