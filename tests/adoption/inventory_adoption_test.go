//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const inventoryProductApp = "services/inventory"

func TestInventoryAdoption(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	t.Setenv("GOTOOLCHAIN", "local")

	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	bin := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{"endpoint", "idempotency", "runtime", "postgres", "web"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal/platform", pkg), os.DirFS(filepath.Join(root, "internal/platform", pkg))))
	}
	dst := filepath.Join(dir, inventoryProductApp)
	src := filepath.Join(root, "examples/inventory")
	write(t, filepath.Join(dst, "verify.sql"), read(t, filepath.Join(src, "verify.sql")))
	for _, sub := range []string{"cmd", "internal", "migrations"} {
		check(t, os.CopyFS(filepath.Join(dst, sub), os.DirFS(filepath.Join(src, sub))))
	}
	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		raw := read(t, path)
		if !bytes.Contains(raw, []byte("example.com/backend")) {
			return nil
		}
		out := bytes.ReplaceAll(raw, []byte("example.com/backend/examples/inventory"), []byte("example.org/acme/"+inventoryProductApp))
		out = bytes.ReplaceAll(out, []byte("example.com/backend"), []byte("example.org/acme"))
		write(t, path, out)
		return nil
	}))

	run(t, dir, "go", "mod", "tidy")
	modFile := string(read(t, filepath.Join(dir, "go.mod")))
	for _, forbidden := range []string{"example.com/backend", "replace ", "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2"} {
		if strings.Contains(modFile, forbidden) {
			t.Fatalf("inventory product pulled unexpected dependency %q", forbidden)
		}
	}
	run(t, dir, "go", "mod", "verify")

	testOut := run(t, dir, "go", "test", "-mod=readonly", "-race", "-count=1", "-v", "./...")
	if strings.Contains(testOut, "--- SKIP:") {
		t.Fatalf("unexpected skipped tests in inventory product:\n%s", testOut)
	}
	for _, required := range []string{
		"--- PASS: TestValidReasonRejectsTimeoutAndWrongOutcome (",
		"--- PASS: TestStoreFailsClosedOnZeroValueAndInvalidInputs (",
		"--- PASS: TestHandlersRejectUnauthorizedAndBadKeysBeforeBodyRead (",
		"--- PASS: TestHandlersValidateStrictInputAndRejectTimeoutRelease (",
	} {
		if !strings.Contains(testOut, required) {
			t.Fatalf("missing expected test pass %q in inventory product", required)
		}
	}

	runtimeDeps := run(t, dir, "go", "list", "-deps", "./"+inventoryProductApp+"/internal/stock", "./"+inventoryProductApp+"/internal/handler")
	for _, forbidden := range []string{"github.com/pressly/goose/v3", "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2", "example.com/backend"} {
		if strings.Contains(runtimeDeps, forbidden) {
			t.Fatalf("inventory runtime packages pulled forbidden dependency %q", forbidden)
		}
	}

	migrateBin := filepath.Join(bin, "inventory-migrate")
	run(t, dir, "go", "build", "-mod=readonly", "-o", migrateBin, "./"+inventoryProductApp+"/cmd/migrate")
	migrateInfo := run(t, dir, "go", "version", "-m", migrateBin)
	if !strings.Contains(migrateInfo, "github.com/pressly/goose/v3") || strings.Contains(migrateInfo, "github.com/riverqueue/") {
		t.Fatalf("unexpected inventory migrator dependencies")
	}

	serviceDir := filepath.Join(dir, inventoryProductApp)
	plan := run(t, serviceDir, migrateBin, "--plan")
	if !strings.Contains(plan, "app") || strings.Contains(plan, "worker") {
		t.Fatalf("unexpected inventory migration plan: %s", plan)
	}

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "inventory", "app")
	migCfg := cluster.Config("inventory_migrator")

	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "applied=1")
	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")

	verifyPath := filepath.Join(serviceDir, "verify.sql")
	origVerify := read(t, verifyPath)
	write(t, verifyPath, []byte("SELECT false;"))
	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "migration_postconditions")
	write(t, verifyPath, origVerify)
	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")

	write(t, filepath.Join(serviceDir, "cmd/runtimecheck/main.go"), []byte(inventoryRuntimeCheckSource))
	runtimeBin := filepath.Join(bin, "inventory-runtime")
	run(t, dir, "go", "build", "-mod=readonly", "-race", "-o", runtimeBin, "./"+inventoryProductApp+"/cmd/runtimecheck")
	runtimeInfo := run(t, dir, "go", "version", "-m", runtimeBin)
	if strings.Contains(runtimeInfo, "example.com/backend") || strings.Contains(runtimeInfo, "github.com/pressly/goose/v3") {
		t.Fatalf("unexpected inventory runtime binary dependencies")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, cluster.AdminDSN("inventory"))
	check(t, err)
	t.Cleanup(admin.Close)

	tenant := uuid.Must(uuid.NewV7())
	principal := uuid.Must(uuid.NewV7())
	const sku = "ADOPT-QTY-3"
	_, err = admin.Exec(ctx, "INSERT INTO app.stock_item (tenant_id, sku, available) VALUES ($1, $2, 3)", tenant, sku)
	check(t, err)

	appCfg := cluster.Config("inventory_app")
	outFile := filepath.Join(bin, "result.json")

	runInventoryRuntime(t, runtimeBin, serviceDir, appCfg, outFile, "check")

	order1 := uuid.Must(uuid.NewV7())
	resKey1 := uuid.Must(uuid.NewV7())
	first := runInventoryRuntime(t, runtimeBin, serviceDir, appCfg, outFile,
		"reserve", tenant.String(), principal.String(), order1.String(), resKey1.String(), sku, "2")
	if first.Err != "" || first.Outcome != "created" || first.Quantity != 2 || first.ID == "" {
		t.Fatalf("adopted reserve(2) got %+v, want created quantity=2", first)
	}
	res1ID, err := uuid.Parse(first.ID)
	check(t, err)
	assertAdoptedInventoryState(t, ctx, admin, tenant, sku, 1, 1, 2, 0)

	order2 := uuid.Must(uuid.NewV7())
	resKey2 := uuid.Must(uuid.NewV7())
	second := runInventoryRuntime(t, runtimeBin, serviceDir, appCfg, outFile,
		"reserve", tenant.String(), principal.String(), order2.String(), resKey2.String(), sku, "2")
	if second.Err != "unavailable" {
		t.Fatalf("adopted second reserve(2) got %+v, want unavailable", second)
	}
	assertAdoptedInventoryState(t, ctx, admin, tenant, sku, 1, 1, 2, 0)

	relKey := uuid.Must(uuid.NewV7())
	rel1 := runInventoryRuntime(t, runtimeBin, serviceDir, appCfg, outFile,
		"release", tenant.String(), principal.String(), res1ID.String(), order1.String(), relKey.String(), "payment_declined", "pay-adopt-qty")
	if rel1.Err != "" || rel1.Outcome != "released" || rel1.Replayed || rel1.ReservationID != res1ID.String() {
		t.Fatalf("adopted first release got %+v, want non-replayed released", rel1)
	}
	assertAdoptedInventoryState(t, ctx, admin, tenant, sku, 3, 1, 2, 1)

	rel2 := runInventoryRuntime(t, runtimeBin, serviceDir, appCfg, outFile,
		"release", tenant.String(), principal.String(), res1ID.String(), order1.String(), relKey.String(), "payment_declined", "pay-adopt-qty")
	if rel2.Err != "" || rel2.Outcome != "released" || !rel2.Replayed || rel2.ReservationID != res1ID.String() {
		t.Fatalf("adopted second release got %+v, want replayed released", rel2)
	}
	assertAdoptedInventoryState(t, ctx, admin, tenant, sku, 3, 1, 2, 1)
}

type adoptedRuntimeResult struct {
	ID            string `json:"id"`
	ReservationID string `json:"reservationId"`
	Outcome       string `json:"outcome"`
	Quantity      int64  `json:"quantity"`
	Replayed      bool   `json:"replayed"`
	Err           string `json:"err"`
}

func runInventoryRuntime(t *testing.T, binary, workdir string, cfg postgres.Config, outFile string, args ...string) adoptedRuntimeResult {
	t.Helper()
	_ = os.Remove(outFile)
	fullArgs := append([]string{outFile}, args...)
	cmd := exec.CommandContext(t.Context(), binary, fullArgs...)
	cmd.Dir = workdir
	cmd.Env = append(cleanPGEnv(os.Environ()),
		"DATA_ADDRESS="+cfg.Address,
		"DATA_PASSWORD_FILE="+cfg.PasswordFile,
		"DATA_CA_FILE="+cfg.CAFile,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("inventory runtime %v failed: %v\n%s", args, err, out)
	}
	if len(args) > 0 && args[0] == "check" {
		return adoptedRuntimeResult{}
	}
	var res adoptedRuntimeResult
	check(t, json.Unmarshal(read(t, outFile), &res))
	return res
}

func assertAdoptedInventoryState(t *testing.T, ctx context.Context, admin *pgxpool.Pool, tenant uuid.UUID, sku string, wantAvail, wantResCount, wantResQty, wantReleased int64) {
	t.Helper()
	var avail, resCount, resQty, releasedCount int64
	check(t, admin.QueryRow(ctx, "SELECT available FROM app.stock_item WHERE tenant_id = $1 AND sku = $2", tenant, sku).Scan(&avail))
	check(t, admin.QueryRow(ctx, "SELECT count(*), COALESCE(SUM(quantity), 0) FROM app.stock_reservation WHERE tenant_id = $1 AND sku = $2", tenant, sku).Scan(&resCount, &resQty))
	check(t, admin.QueryRow(ctx, `SELECT count(*) FROM app.stock_reservation_decision d
		JOIN app.stock_reservation r ON r.tenant_id = d.tenant_id AND r.reservation_id = d.reservation_id
		WHERE r.tenant_id = $1 AND r.sku = $2 AND d.outcome = 'released'`, tenant, sku).Scan(&releasedCount))
	if avail != wantAvail || resCount != wantResCount || resQty != wantResQty || releasedCount != wantReleased {
		t.Fatalf("independent DB state for %s: available=%d (want %d), reservations=%d (want %d), qty=%d (want %d), released=%d (want %d)",
			sku, avail, wantAvail, resCount, wantResCount, resQty, wantResQty, releasedCount, wantReleased)
	}
}

const inventoryRuntimeCheckSource = `package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"example.org/acme/internal/platform/idempotency"
	"example.org/acme/internal/platform/postgres"
	"example.org/acme/services/inventory/internal/stock"

	"github.com/google/uuid"
)

type output struct {
	ID            string ` + "`json:\"id,omitempty\"`" + `
	ReservationID string ` + "`json:\"reservationId,omitempty\"`" + `
	Outcome       string ` + "`json:\"outcome,omitempty\"`" + `
	Quantity      int64  ` + "`json:\"quantity,omitempty\"`" + `
	Replayed      bool   ` + "`json:\"replayed,omitempty\"`" + `
	Err           string ` + "`json:\"err,omitempty\"`" + `
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: runtimecheck <out> <check|reserve|release> ...")
		os.Exit(2)
	}
	outPath, action := os.Args[1], os.Args[2]
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "inventory", postgres.Config{
		Address:      os.Getenv("DATA_ADDRESS"),
		Database:     "inventory",
		User:         "inventory_app",
		PasswordFile: os.Getenv("DATA_PASSWORD_FILE"),
		CAFile:       os.Getenv("DATA_CA_FILE"),
		MaxConns:     2,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer pool.Close()

	store := stock.Store{
		DB: pool,
		Authorize: func(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
			return nil
		},
	}

	var result output
	switch action {
	case "check":
		if err := store.CheckStartup(ctx); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if !store.Ready(ctx) {
			fmt.Fprintln(os.Stderr, "store not ready")
			os.Exit(1)
		}
		return
	case "reserve":
		if len(os.Args) != 9 {
			fmt.Fprintln(os.Stderr, "bad reserve args")
			os.Exit(2)
		}
		qty, err := strconv.ParseInt(os.Args[8], 10, 64)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		actor := stock.Actor{TenantID: uuid.MustParse(os.Args[3]), PrincipalID: uuid.MustParse(os.Args[4])}
		res, out, err := store.Reserve(ctx, actor, stock.ReserveRequest{
			OrderID:  uuid.MustParse(os.Args[5]),
			Key:      uuid.MustParse(os.Args[6]),
			SKU:      os.Args[7],
			Quantity: qty,
		})
		if errors.Is(err, stock.ErrUnavailable) {
			result.Err = "unavailable"
		} else if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		} else {
			result.ID = res.ID.String()
			result.Outcome = string(out)
			result.Quantity = res.Quantity
		}
	case "release":
		if len(os.Args) != 10 {
			fmt.Fprintln(os.Stderr, "bad release args")
			os.Exit(2)
		}
		actor := stock.Actor{TenantID: uuid.MustParse(os.Args[3]), PrincipalID: uuid.MustParse(os.Args[4])}
		dec, err := store.Release(ctx, actor, stock.DecisionRequest{
			ReservationID: uuid.MustParse(os.Args[5]),
			OrderID:       uuid.MustParse(os.Args[6]),
			Key:           uuid.MustParse(os.Args[7]),
			Reason:        stock.Reason(os.Args[8]),
			EvidenceRef:   os.Args[9],
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		result.ReservationID = dec.ReservationID.String()
		result.Outcome = string(dec.Outcome)
		result.Replayed = dec.Replayed
	default:
		fmt.Fprintf(os.Stderr, "unknown action %q\n", action)
		os.Exit(2)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := os.WriteFile(outPath, raw, 0600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
`

func runInventoryMigrate(t *testing.T, binary, workdir string, cfg postgres.Config, expect string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary)
	cmd.Dir = workdir
	cmd.Env = append(cleanPGEnv(os.Environ()),
		"DATA_ADDRESS="+cfg.Address,
		"DATA_PASSWORD_FILE="+cfg.PasswordFile,
		"DATA_CA_FILE="+cfg.CAFile,
	)
	out, err := cmd.CombinedOutput()
	got := strings.TrimSpace(string(out))
	wantErr := !strings.HasPrefix(expect, "applied=")
	if (err != nil) != wantErr || got != expect {
		t.Fatalf("inventory migrate got %q (err=%v), want %q", got, err, expect)
	}
}
