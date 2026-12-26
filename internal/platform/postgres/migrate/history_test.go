package migrate

import (
	"errors"
	"testing"
)

func TestPlanChecksumBackfill(t *testing.T) {
	s1 := source{Version: 1, Name: "00001_init.sql", SHA256: "sha256:aaa"}
	s2 := source{Version: 4, Name: "00004_next.sql", SHA256: "sha256:bbb"}
	s3 := source{Version: 9, Name: "00009_more.sql", SHA256: "sha256:ccc"}
	all := []source{s1, s2, s3}

	t.Run("fresh_db_no_goose_no_recorded", func(t *testing.T) {
		got, err := planChecksumBackfill(all, nil, nil)
		if err != nil || got != nil {
			t.Fatalf("got (%+v, %v), want (nil, nil)", got, err)
		}
	})

	t.Run("backfills_missing_checksums_in_ascending_order", func(t *testing.T) {
		recorded := map[int64]checksumRow{4: {filename: s2.Name, sha256: s2.SHA256}}
		applied := map[int64]bool{1: true, 4: true, 9: true}
		got, err := planChecksumBackfill(all, recorded, applied)
		if err != nil || len(got) != 2 || got[0].Version != 1 || got[1].Version != 9 {
			t.Fatalf("got (%+v, %v), want [v1, v9]", got, err)
		}
	})

	t.Run("backfills_only_applied_prefix", func(t *testing.T) {
		recorded := map[int64]checksumRow{1: {filename: s1.Name, sha256: s1.SHA256}}
		applied := map[int64]bool{1: true, 4: true}
		got, err := planChecksumBackfill(all, recorded, applied)
		if err != nil || len(got) != 1 || got[0].Version != 4 {
			t.Fatalf("got (%+v, %v), want [v4]", got, err)
		}
	})

	for name, run := range map[string]func() ([]source, error){
		"recorded_without_goose": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{1: {filename: s1.Name, sha256: s1.SHA256}}, nil)
		},
		"checksum_drift": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{1: {filename: s1.Name, sha256: "sha256:other"}}, map[int64]bool{1: true})
		},
		"unknown_applied_version": func() ([]source, error) {
			return planChecksumBackfill(all, nil, map[int64]bool{1: true, 99: true})
		},
		"recorded_future_version": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{4: {filename: s2.Name, sha256: s2.SHA256}}, map[int64]bool{1: true})
		},
		"renamed_migration": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{1: {filename: "00001_renamed.sql", sha256: s1.SHA256}}, map[int64]bool{1: true})
		},
		"more_applied_versions_than_sources": func() ([]source, error) {
			return planChecksumBackfill(all, nil, map[int64]bool{1: true, 4: true, 9: true, 99: true})
		},
		"recorded_but_unapplied_in_goose": func() ([]source, error) {
			return planChecksumBackfill(all, map[int64]checksumRow{1: {filename: s1.Name, sha256: s1.SHA256}}, map[int64]bool{1: false})
		},
		"gap_in_applied_prefix": func() ([]source, error) {
			return planChecksumBackfill(all, nil, map[int64]bool{1: true, 9: true})
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := run(); !errors.Is(err, ErrHistory) || got != nil {
				t.Fatalf("%s: got (%+v, %v), want ErrHistory", name, got, err)
			}
		})
	}
}
