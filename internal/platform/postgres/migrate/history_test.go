package migrate

import (
	"errors"
	"testing"
)

func TestPlanChecksumBackfill(t *testing.T) {
	s1 := source{Version: 1, Name: "00001_init.sql", SHA256: "sha256:aaa"}
	s2 := source{Version: 2, Name: "00002_next.sql", SHA256: "sha256:bbb"}
	s3 := source{Version: 3, Name: "00003_more.sql", SHA256: "sha256:ccc"}
	all := []source{s1, s2, s3}

	t.Run("fresh_db_no_goose_no_recorded", func(t *testing.T) {
		got, err := planChecksumBackfill(all, nil, nil, false)
		if err != nil || len(got) != 0 {
			t.Fatalf("got (%+v, %v), want empty nil", got, err)
		}
	})

	t.Run("backfills_missing_checksums_in_ascending_order", func(t *testing.T) {
		recorded := map[int64]checksumRow{1: {filename: s1.Name, sha256: s1.SHA256}}
		applied := map[int64]bool{1: true, 2: true}
		got, err := planChecksumBackfill(all, recorded, applied, true)
		if err != nil || len(got) != 1 || got[0].Version != 2 {
			t.Fatalf("got (%+v, %v), want [v2]", got, err)
		}
	})

	for name, run := range map[string]func() ([]source, error){
		"recorded_without_goose": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{1: {filename: s1.Name, sha256: s1.SHA256}}, nil, false)
		},
		"checksum_drift": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{1: {filename: s1.Name, sha256: "sha256:other"}}, map[int64]bool{1: true}, true)
		},
		"unknown_applied_version": func() ([]source, error) {
			return planChecksumBackfill(all, nil, map[int64]bool{1: true, 99: true}, true)
		},
		"recorded_missing_from_goose": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{1: {filename: s1.Name, sha256: s1.SHA256}}, map[int64]bool{}, true)
		},
		"gap_before_max_applied": func() ([]source, error) {
			return planChecksumBackfill(all, nil, map[int64]bool{1: true, 3: true}, true)
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := run(); !errors.Is(err, ErrHistory) || got != nil {
				t.Fatalf("%s: got (%+v, %v), want ErrHistory", name, got, err)
			}
		})
	}
}
