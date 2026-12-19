//go:build data

package probe_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type stockLine struct {
	SKU      int32
	Quantity int64
}

type stockKey struct {
	space, order, reservation int32
}

type stockAction func(context.Context, pgx.Tx) error

var (
	errInvalidLines = errors.New("invalid stock lines")
	errUnavailable  = errors.New("stock unavailable")
	errNotReserved  = errors.New("no matching reservation")
)

func (k stockKey) take(ctx context.Context, tx pgx.Tx, sku int32, quantity int64) error {
	tag, err := tx.Exec(ctx, `WITH taken AS (
 UPDATE stock_probe.item SET available=available-$3
 WHERE space_id=$1 AND sku=$2 AND available >= $3 AND $3 > 0 RETURNING space_id, sku
)
INSERT INTO stock_probe.reservation (space_id,sku,quantity,order_id,id)
SELECT space_id,sku,$3,$4,$5 FROM taken`, k.space, sku, quantity, k.order, k.reservation)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errUnavailable
	}
	return nil
}

func (k stockKey) reserve(lines ...stockLine) stockAction {
	return func(ctx context.Context, tx pgx.Tx) error {
		if len(lines) == 0 {
			return errInvalidLines
		}
		totals := make(map[int32]int64)
		var skus []int32
		for _, line := range lines {
			if line.Quantity <= 0 || totals[line.SKU] > math.MaxInt64-line.Quantity {
				return errInvalidLines
			}
			if totals[line.SKU] == 0 {
				skus = append(skus, line.SKU)
			}
			totals[line.SKU] += line.Quantity
		}
		rows, err := tx.Query(ctx, `SELECT sku,available FROM stock_probe.item
 WHERE space_id=$1 AND sku=ANY($2) ORDER BY sku FOR NO KEY UPDATE`, k.space, skus)
		if err != nil {
			return err
		}
		items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[stockLine])
		if err != nil {
			return err
		}
		if len(items) != len(skus) {
			return errUnavailable
		}
		for _, item := range items {
			if item.Quantity < totals[item.SKU] {
				return errUnavailable
			}
		}
		for _, item := range items {
			if err := k.take(ctx, tx, item.SKU, totals[item.SKU]); err != nil {
				return err
			}
		}
		return nil
	}
}

func (k stockKey) release(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `SELECT i.sku FROM stock_probe.item i
 JOIN stock_probe.reservation r USING (space_id,sku)
 WHERE r.space_id=$1 AND r.order_id=$2 AND r.id=$3 ORDER BY i.sku FOR NO KEY UPDATE OF i`,
		k.space, k.order, k.reservation)
	if err != nil {
		return err
	}
	skus, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	if err != nil {
		return err
	}
	if len(skus) == 0 {
		return errNotReserved
	}
	tag, err := tx.Exec(ctx, `WITH released AS (
 UPDATE stock_probe.reservation SET state='released'
 WHERE space_id=$1 AND order_id=$2 AND id=$3 AND sku=ANY($4) AND state='reserved'
 RETURNING space_id,sku,quantity
)
UPDATE stock_probe.item i SET available=i.available+r.quantity
FROM released r WHERE i.space_id=r.space_id AND i.sku=r.sku`, k.space, k.order, k.reservation, skus)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(skus)) {
		return errNotReserved
	}
	return nil
}

func (action stockAction) run(ctx context.Context, c *pgx.Conn) error {
	return pgx.BeginFunc(ctx, c, func(tx pgx.Tx) error { return action(ctx, tx) })
}

func contendStock(t *testing.T, observer *pgx.Conn, first, next stockAction, rollback bool, blocked func()) error {
	t.Helper()
	a, b := session(t, "notes_app"), session(t, "notes_app")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := a.Begin(ctx)
	if err != nil {
		t.Fatalf("first begin failed: %s", sqlState(err))
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := first(ctx, tx); err != nil {
		t.Fatalf("first stock operation failed: %s", sqlState(err))
	}
	holder, waiter := a.PgConn().PID(), b.PgConn().PID()
	var outcome error
	done := make(chan struct{})
	go func() {
		defer close(done)
		outcome = next.run(ctx, b)
	}()
	defer func() {
		cancel()
		<-done
	}()
	for {
		var waiting bool
		err := observer.QueryRow(ctx, "SELECT $1::integer=ANY(pg_blocking_pids($2))", holder, waiter).Scan(&waiting)
		if err != nil {
			t.Fatalf("stock overlap unconfirmed: %s", sqlState(err))
		}
		if waiting {
			break
		}
		select {
		case <-done:
			t.Fatalf("contender finished without waiting: %s", sqlState(outcome))
		case <-time.After(5 * time.Millisecond):
		}
	}
	if blocked != nil {
		blocked()
	}
	if rollback {
		err = tx.Rollback(ctx)
	} else {
		err = tx.Commit(ctx)
	}
	if err != nil {
		t.Fatalf("first transaction failed: %s", sqlState(err))
	}
	<-done
	return outcome
}

func TestStock(t *testing.T) {
	observer := session(t, "postgres")
	execSQL(t, observer, "CREATE SCHEMA stock_probe")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := observer.Exec(ctx, "DROP SCHEMA stock_probe CASCADE"); err != nil {
			t.Errorf("stock cleanup failed: %s", sqlState(err))
		}
	})
	execSQL(t, observer, "GRANT USAGE,CREATE ON SCHEMA stock_probe TO notes_migrator; GRANT USAGE ON SCHEMA stock_probe TO notes_app")
	owner := session(t, "notes_migrator")
	execSQL(t, owner, `
CREATE TABLE stock_probe.item (
 space_id integer, sku integer, available bigint NOT NULL CHECK (available>=0),
 PRIMARY KEY(space_id,sku)
);
CREATE TABLE stock_probe.reservation (
 space_id integer, sku integer, quantity bigint NOT NULL CHECK (quantity>0),
 order_id integer NOT NULL, id integer, state text NOT NULL DEFAULT 'reserved' CHECK (state IN ('reserved','released')),
 PRIMARY KEY(space_id,id,sku), FOREIGN KEY(space_id,sku) REFERENCES stock_probe.item
);
GRANT SELECT, UPDATE(available) ON stock_probe.item TO notes_app;
GRANT SELECT, INSERT, UPDATE(state) ON stock_probe.reservation TO notes_app;
INSERT INTO stock_probe.item VALUES (1,3,7),(1,2,7),(1,1,7),(2,1,7),(2,2,7),(2,3,7),(2,4,7),(3,1,1),(4,1,1)`)

	for _, test := range []struct {
		name     string
		space    int32
		rollback bool
	}{{"last_unit_commit", 3, false}, {"last_unit_rollback", 4, true}} {
		t.Run(test.name, func(t *testing.T) {
			take := func(id int32) stockAction {
				return func(ctx context.Context, tx pgx.Tx) error {
					return (stockKey{test.space, id, id}).take(ctx, tx, 1, 1)
				}
			}
			err := contendStock(t, observer, take(1), take(2), test.rollback, nil)
			winner, want := 1, errUnavailable
			if test.rollback {
				winner, want = 2, nil
			}
			if !errors.Is(err, want) {
				t.Fatalf("unexpected last-unit outcome: %s", sqlState(err))
			}
			assertSQL(t, observer, "SELECT available=0 FROM stock_probe.item WHERE space_id=$1 AND sku=1", test.space)
			assertSQL(t, observer, `SELECT count(*)=1 AND bool_and(id=$2 AND order_id=$2 AND sku=1 AND quantity=1 AND state='reserved')
 FROM stock_probe.reservation WHERE space_id=$1`, test.space, winner)
		})
	}

	t.Run("multiple_items", func(t *testing.T) {
		app := session(t, "notes_app")
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		first, second := stockKey{1, 10, 100}, stockKey{1, 20, 200}
		for _, lines := range [][]stockLine{nil, {{1, 0}}, {{1, 3}, {1, -1}}, {{1, math.MaxInt64}, {1, 1}}} {
			if err := first.reserve(lines...).run(ctx, app); !errors.Is(err, errInvalidLines) {
				t.Fatalf("invalid lines %v: %s", lines, sqlState(err))
			}
		}
		for _, lines := range [][]stockLine{{{1, 1}, {4, 1}}, {{1, 1}, {2, 4}, {2, 4}}, {{1, math.MaxInt64 - 1}, {1, 1}}} {
			if err := first.reserve(lines...).run(ctx, app); !errors.Is(err, errUnavailable) {
				t.Fatalf("unavailable lines %v: %s", lines, sqlState(err))
			}
		}
		assertSQL(t, observer, "SELECT bool_and(available=7) FROM stock_probe.item WHERE space_id IN (1,2)")
		assertSQL(t, observer, "SELECT count(*)=0 FROM stock_probe.reservation WHERE space_id IN (1,2)")
		_, err := app.Exec(ctx, "INSERT INTO stock_probe.reservation VALUES (1,4,1,99,99)")
		if sqlState(err) != "23503" {
			t.Fatalf("missing foreign key denial: %s", sqlState(err))
		}
		err = contendStock(t, observer,
			first.reserve(stockLine{2, 1}, stockLine{3, 2}, stockLine{2, 2}),
			second.reserve(stockLine{3, 1}, stockLine{2, 1}, stockLine{1, 1}), false, func() {
				_, err := observer.Exec(ctx, "SELECT sku FROM stock_probe.item WHERE space_id=1 AND sku=1 FOR NO KEY UPDATE NOWAIT")
				if sqlState(err) != "55P03" {
					t.Fatalf("lower SKU was not locked first: %s", sqlState(err))
				}
				execSQL(t, app, `BEGIN; SET LOCAL lock_timeout='500ms';
 INSERT INTO stock_probe.reservation VALUES (1,3,1,99,99); ROLLBACK`)
			})
		if err != nil {
			t.Fatalf("opposite-order reservation failed: %s", sqlState(err))
		}
		err = first.reserve(stockLine{1, 1}, stockLine{2, 1}).run(ctx, app)
		if sqlState(err) != "23505" {
			t.Fatalf("late reservation conflict: %s", sqlState(err))
		}
		for _, wrong := range []stockKey{{2, 10, 100}, {1, 20, 100}, {1, 10, 200}} {
			if err := stockAction(wrong.release).run(ctx, app); !errors.Is(err, errNotReserved) {
				t.Fatalf("unmatched release %v: %s", wrong, sqlState(err))
			}
		}
		assertSQL(t, observer, "SELECT array_agg(available ORDER BY sku)=ARRAY[6,3,4]::bigint[] FROM stock_probe.item WHERE space_id=1")
		assertSQL(t, observer, `SELECT count(*)=5 AND bool_and(state='reserved') AND
 array_agg(quantity ORDER BY sku) FILTER(WHERE id=100 AND order_id=10)=ARRAY[3,2]::bigint[] AND
 array_agg(quantity ORDER BY sku) FILTER(WHERE id=200 AND order_id=20)=ARRAY[1,1,1]::bigint[]
 FROM stock_probe.reservation WHERE space_id=1`)
		if err := contendStock(t, observer, first.release, first.release, false, nil); !errors.Is(err, errNotReserved) {
			t.Fatalf("concurrent release: %s", sqlState(err))
		}
		if err := stockAction(first.release).run(ctx, app); !errors.Is(err, errNotReserved) {
			t.Fatalf("repeated release: %s", sqlState(err))
		}
		assertSQL(t, observer, "SELECT count(*)=3 AND bool_and(available=6) FROM stock_probe.item WHERE space_id=1")
		assertSQL(t, observer, `SELECT count(*)=5 AND bool_and((id=100 AND state='released') OR (id=200 AND state='reserved'))
 FROM stock_probe.reservation WHERE space_id=1`)
		assertSQL(t, observer, "SELECT count(*)=4 AND bool_and(available=7) FROM stock_probe.item WHERE space_id=2")
		assertSQL(t, observer, "SELECT count(*)=0 FROM stock_probe.reservation WHERE space_id=2")
	})
}
