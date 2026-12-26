package contract_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

var (
	migrationFilePattern = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)
	noTxForbiddenSQL     = regexp.MustCompile(`(?i)\b(BEGIN|START\s+TRANSACTION|COMMIT|ROLLBACK|ABORT|SAVEPOINT|RELEASE|END|PREPARE\s+TRANSACTION)\b`)
	singleQuotedSQL      = regexp.MustCompile(`'(?:''|[^'])*'`)
)

func validateGooseMigrationSource(data []byte) error {
	if bytes.IndexByte(data, 0) >= 0 {
		return errors.New("contains NUL byte")
	}
	var up, noTx, inBlock, hasSQL bool
	var body strings.Builder
	for raw := range bytes.Lines(data) {
		line := strings.TrimSpace(string(raw))
		hasGoose := strings.Contains(strings.ToLower(line), "+goose")
		if strings.HasPrefix(line, "--") && hasGoose {
			if !bytes.HasPrefix(raw, []byte("--")) {
				return fmt.Errorf("indented goose directive %q", line)
			}
			switch line {
			case "-- +goose NO TRANSACTION":
				if up || noTx {
					return errors.New("invalid placement or duplicate NO TRANSACTION")
				}
				noTx = true
			case "-- +goose Up":
				if up {
					return errors.New("duplicate -- +goose Up")
				}
				up = true
			case "-- +goose Down":
				return errors.New("down migrations are forbidden")
			case "-- +goose StatementBegin":
				if !up || noTx || inBlock {
					return errors.New("invalid StatementBegin")
				}
				inBlock = true
			case "-- +goose StatementEnd":
				if !up || noTx || !inBlock {
					return errors.New("invalid StatementEnd")
				}
				inBlock = false
			default:
				return fmt.Errorf("unsupported goose directive %q", line)
			}
			continue
		}
		if hasGoose {
			return errors.New("unexpected +goose token outside comment directive")
		}
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		if !up {
			return errors.New("SQL statement before -- +goose Up")
		}
		hasSQL = true
		body.WriteString(stripLineComment(line))
		body.WriteByte('\n')
	}
	if !up || inBlock || !hasSQL {
		return fmt.Errorf("incomplete migration (up=%t inBlock=%t hasSQL=%t)", up, inBlock, hasSQL)
	}
	if noTx {
		cleaned := singleQuotedSQL.ReplaceAllString(body.String(), "''")
		if match := noTxForbiddenSQL.FindString(cleaned); match != "" {
			return fmt.Errorf("transactional statement %q forbidden in NO TRANSACTION migration", match)
		}
	}
	return nil
}

func stripLineComment(line string) string {
	inQuote := false
	for i := range len(line) {
		if line[i] == '\'' {
			inQuote = !inQuote
			continue
		}
		if !inQuote && line[i] == '-' && i+1 < len(line) && line[i+1] == '-' {
			return line[:i]
		}
	}
	return line
}

func TestRepositoryMigrationSourcesContract(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}

	var migDirs []string
	var standaloneGoose []string
	for _, base := range []string{"examples", "tests/fixtures", "internal/platform"} {
		walkRoot := filepath.Join(root, base)
		err := filepath.WalkDir(walkRoot, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			info, err := os.Lstat(path)
			if err != nil {
				return err
			}
			if d.IsDir() && d.Name() == "migrations" {
				if info.Mode()&os.ModeSymlink != 0 {
					t.Errorf("%s: migration directory must not be a symlink", path)
				}
				migDirs = append(migDirs, path)
				return nil
			}
			if !d.IsDir() && strings.HasSuffix(d.Name(), ".sql") {
				if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
					t.Errorf("%s: SQL file must be a regular non-symlink file", path)
				}
				if filepath.Base(filepath.Dir(path)) != "migrations" && migrationFilePattern.MatchString(d.Name()) {
					standaloneGoose = append(standaloneGoose, path)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(migDirs) < 14 {
		t.Fatalf("found %d migration directories, want at least 14", len(migDirs))
	}
	slices.Sort(migDirs)
	for _, dir := range migDirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) == 0 {
			t.Errorf("%s: empty migrations directory", dir)
			continue
		}
		var prev int64
		for _, entry := range entries {
			full := filepath.Join(dir, entry.Name())
			info, err := os.Lstat(full)
			if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
				t.Errorf("%s: must be a regular non-symlink file", full)
				continue
			}
			m := migrationFilePattern.FindStringSubmatch(entry.Name())
			if m == nil {
				t.Errorf("%s: invalid migration filename (want 00001_name.sql)", full)
				continue
			}
			ver, err := strconv.ParseInt(m[1], 10, 64)
			if err != nil || ver <= prev {
				t.Errorf("%s: version %d must be strictly greater than %d", full, ver, prev)
				continue
			}
			prev = ver
			data, err := os.ReadFile(full)
			if err != nil {
				t.Errorf("%s: %v", full, err)
				continue
			}
			if err := validateGooseMigrationSource(data); err != nil {
				t.Errorf("%s: %v", full, err)
			}
		}
	}
	for _, full := range standaloneGoose {
		data, err := os.ReadFile(full)
		if err != nil {
			t.Errorf("%s: %v", full, err)
			continue
		}
		if err := validateGooseMigrationSource(data); err != nil {
			t.Errorf("%s: %v", full, err)
		}
	}
}

func TestValidateGooseMigrationSourceFalsification(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		wantErr bool
	}{
		{"valid_tx", "-- +goose Up\nCREATE TABLE app.t (id bigint PRIMARY KEY);\n", false},
		{"valid_statement_block", "-- +goose Up\n-- +goose StatementBegin\nDO $$ BEGIN END $$;\n-- +goose StatementEnd\n", false},
		{"valid_no_tx", "-- +goose NO TRANSACTION\n-- +goose Up\nCREATE INDEX CONCURRENTLY IF NOT EXISTS idx ON app.t (id) WHERE status <> 'begin';\n", false},
		{"missing_up", "CREATE TABLE app.t (id bigint);\n", true},
		{"has_down", "-- +goose Up\nSELECT 1;\n-- +goose Down\nDROP TABLE app.t;\n", true},
		{"sql_before_up", "SELECT 1;\n-- +goose Up\nSELECT 2;\n", true},
		{"unclosed_block", "-- +goose Up\n-- +goose StatementBegin\nSELECT 1;\n", true},
		{"begin_in_no_tx", "-- +goose NO TRANSACTION\n-- +goose Up\nBEGIN;\nCREATE INDEX CONCURRENTLY idx ON app.t (id);\nCOMMIT;\n", true},
		{"rollback_in_no_tx", "-- +goose NO TRANSACTION\n-- +goose Up\nROLLBACK;\n", true},
		{"no_tx_after_up", "-- +goose Up\n-- +goose NO TRANSACTION\nCREATE INDEX CONCURRENTLY idx ON app.t (id);\n", true},
		{"empty_up", "-- +goose Up\n-- only comment\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateGooseMigrationSource([]byte(tc.sql))
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateGooseMigrationSource(%s) err=%v, wantErr=%t", tc.name, err, tc.wantErr)
			}
		})
	}
}
