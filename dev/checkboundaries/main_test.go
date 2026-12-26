package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testModulePrefix = "example.com/product/"

func TestRunUsesDeclaredModule(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("GOWORK", "off")
	t.Setenv("CGO_ENABLED", "1")
	t.Setenv("GOFLAGS", "-race")
	write := func(name, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.com/product\n\ngo 1.27.5\n")
	write("internal/platform/web/web.go", "package web\n")
	write("examples/notes/integration/probe.go", "package integration\n")
	write("examples/notes/notes.go", "package notes\n")
	if err := run(t.Context()); err != nil {
		t.Fatalf("check renamed module without prohibited import: %v", err)
	}

	write("examples/notes/notes.go", "package notes\nimport _ \"example.com/product/examples/notes/integration\"\n")
	err := run(t.Context())
	const want = "example.com/product/examples/notes imports example.com/product/examples/notes/integration: example packages outside integration cannot import integration packages"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("check renamed module = %v, want %q", err, want)
	}

	write("go.mod", "go 1.27.5\n")
	err = run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "go.mod: missing module declaration") {
		t.Fatalf("check without module directive = %v, want missing module declaration", err)
	}
}

func TestCheckGoMod(t *testing.T) {
	valid := `module example.com/backend

go 1.27.5

require (
	github.com/google/uuid2 v1.0.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/pkg/errors-extra v1.0.0
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
)
`
	prefix, err := checkGoMod("go.mod", []byte(valid))
	if err != nil {
		t.Fatalf("valid go.mod rejected: %v", err)
	}
	if prefix != "example.com/backend/" {
		t.Fatalf("checkGoMod() prefix = %q, want example.com/backend/", prefix)
	}

	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{
			name: "banned_indirect_module",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/json-iterator/go v1.1.12 // indirect\n",
			want: "forbidden module github.com/json-iterator/go",
		},
		{
			name: "banned_subpath_module",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/gogo/protobuf/proto v1.3.2 // indirect\n",
			want: "forbidden module github.com/gogo/protobuf/proto",
		},
		{
			name: "banned_direct_google_uuid",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/google/uuid v1.6.0\n",
			want: "forbidden direct module github.com/google/uuid",
		},
		{
			name: "banned_direct_prometheus",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/prometheus/client_golang v1.25.0\n",
			want: "forbidden direct module github.com/prometheus/client_golang",
		},
		{
			name: "banned_go_zero",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/zeromicro/go-zero v1.11.0\n",
			want: "forbidden module github.com/zeromicro/go-zero",
		},
		{
			name: "invalid_syntax",
			body: "not valid go.mod",
			want: "go.mod:",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := checkGoMod("go.mod", []byte(tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("checkGoMod() = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestCheckRuntimeDepsBansJsonIterator(t *testing.T) {
	err := checkRuntimeDeps(testModulePrefix, testModulePrefix+"internal/platform/runtime", "internal/platform/runtime", []string{"github.com/json-iterator/go"})
	if err == nil || !strings.Contains(err.Error(), "json-iterator") {
		t.Fatalf("expected banned module error, got %v", err)
	}
}

func TestCheckPackageEnforcesPlatformTestHelperBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pkg     listedPackage
		wantErr string
	}{
		{
			name: "platform_test_may_import_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/web_test [" + testModulePrefix + "internal/platform/web.test]",
				ForTest:    testModulePrefix + "internal/platform/web",
				Imports:    []string{testModulePrefix + "internal/platform/runtime/oteltest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "example_test_may_import_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "examples/notes/internal/svc [" + testModulePrefix + "examples/notes/internal/svc.test]",
				ForTest:    testModulePrefix + "examples/notes/internal/svc",
				Imports:    []string{testModulePrefix + "internal/platform/postgres/postgrestest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "platform_helper_may_link_testing",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/peer/peertest",
				Imports:    []string{testModulePrefix + "internal/platform/runtime/oteltest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "tests_fixture_may_link_testing",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "tests/fixtures/probe",
				Imports:    []string{testModulePrefix + "internal/platform/runtime/oteltest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "platform_prod_cannot_link_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/web",
				Deps:       []string{testModulePrefix + "internal/platform/runtime/oteltest"},
			},
			wantErr: "oteltest",
		},
		{
			name: "example_prod_cannot_link_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "examples/notes/internal/svc",
				Deps:       []string{testModulePrefix + "internal/platform/postgres/postgrestest"},
			},
			wantErr: "postgrestest",
		},
		{
			name: "prod_cannot_link_testing",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/web",
				Deps:       []string{"testing"},
			},
			wantErr: "links testing",
		},
		{
			name: "example_cannot_cross_import_other_example",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "examples/notes/internal/svc",
				Imports:    []string{testModulePrefix + "examples/invitations"},
			},
			wantErr: "examples/invitations",
		},
		{
			name: "example_may_import_shared_proto_gen",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "examples/inventory/events/subscriber",
				Imports:    []string{testModulePrefix + "examples/payments/events/gen/events/payments/v1"},
			},
		},
		{
			name: "platform_helper_cannot_link_banned_module",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/peer/peertest",
				Deps:       []string{"testing", "github.com/gogo/protobuf/proto"},
			},
			wantErr: "gogo/protobuf",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkPackage(testModulePrefix, tc.pkg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkPackage() = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestCheckCommandAndServingDepsPrefixBoundaries(t *testing.T) {
	const serving = "examples/standalone/cmd/standalone"
	const worker = "examples/payments/cmd/worker"

	for _, tc := range []struct {
		name    string
		from    string
		dep     string
		wantErr bool
	}{
		{"worker_exact_goose_rejected", worker, "github.com/pressly/goose", true},
		{"worker_subpath_goose_rejected", worker, "github.com/pressly/goose/v3", true},
		{"worker_goose_prefix_non_collision_allowed", worker, "github.com/pressly/goose-extra", false},
		{"serving_exact_goose_rejected", serving, "github.com/pressly/goose", true},
		{"serving_subpath_goose_rejected", serving, "github.com/pressly/goose/v3", true},
		{"serving_goose_prefix_non_collision_allowed", serving, "github.com/pressly/goose-extra", false},
		{"serving_exact_nats_rejected", serving, "github.com/nats-io/nats.go", true},
		{"serving_subpath_nats_rejected", serving, "github.com/nats-io/nats.go/jetstream", true},
		{"serving_nats_prefix_non_collision_allowed", serving, "github.com/nats-io/nats.go2", false},
		{"serving_payments_worker_prefix_non_collision_allowed", serving, testModulePrefix + "examples/payments/worker_extra", false},
		{"serving_exact_payments_worker_rejected", serving, testModulePrefix + "examples/payments/worker", true},
		{"serving_exact_resendworker_rejected", serving, testModulePrefix + "internal/platform/mail/resendworker", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkCommandDeps(testModulePrefix, testModulePrefix+tc.from, tc.from, []string{tc.dep})
			if (err != nil) != tc.wantErr {
				t.Fatalf("checkCommandDeps(%q, [%q]) = %v, wantErr=%t", tc.from, tc.dep, err, tc.wantErr)
			}
		})
	}
}

func TestCheckTestFileBuildTags(t *testing.T) {
	for _, tc := range []struct {
		name    string
		src     string
		wantErr string
	}{
		{"allowed_tag", "//go:build integration && unix\n\npackage sample\n", ""},
		{"no_tags", "package sample\n", ""},
		{"plus_build_rejected", "// +build integration\n\npackage sample\n", "sample_test.go:1: use //go:build"},
		{"unregistered_tag_rejected", "\n//go:build customtag\n\npackage sample\n", "sample_test.go:2: unregistered test build tag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkTestFileBuildTags("sample_test.go", []byte(tc.src))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkTestFileBuildTags() = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestCheckGoComments(t *testing.T) {
	for _, tc := range []struct {
		name string
		src  string
	}{
		{
			name: "directives_only",
			src:  "//go:build integration\n\npackage sample\n\n//go:embed schema.sql\nvar schema string\n\nfunc f() {\n\t_ = 1 //nolint:forbidigo // allowed explanation\n}\n",
		},
		{
			name: "generated_file_allows_comments",
			src:  "// Code generated by protoc-gen-go. DO NOT EDIT.\n\npackage sample\n\n// generated doc comment\nfunc f() {}\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkGoComments("sample.go", []byte(tc.src)); err != nil {
				t.Fatalf("valid Go file rejected: %v", err)
			}
		})
	}

	for _, tc := range []struct {
		name string
		src  string
	}{
		{
			name: "package_doc_comment",
			src:  "// Package sample documents the package.\npackage sample\n",
		},
		{
			name: "exported_doc_comment",
			src:  "package sample\n\n// Run executes sample.\nfunc Run() {}\n",
		},
		{
			name: "standalone_line_comment",
			src:  "package sample\n\n// explanatory comment\nfunc f() {}\n",
		},
		{
			name: "trailing_inline_comment",
			src:  "package sample\n\nfunc f() {\n\t_ = 1 // trailing note\n}\n",
		},
		{
			name: "block_comment",
			src:  "package sample\n\n/* block */\nfunc f() {}\n",
		},
		{
			name: "space_before_nolint",
			src:  "package sample\n\nfunc f() {\n\t_ = 1 // nolint:forbidigo\n}\n",
		},
		{
			name: "generated_comment_after_package",
			src:  "package sample\n\n// Code generated by fake. DO NOT EDIT.\nfunc f() {}\n",
		},
		{
			name: "unchecked_export_directive",
			src:  "package sample\n\n//export prose disguised as cgo directive\nfunc f() {}\n",
		},
		{
			name: "unchecked_extern_directive",
			src:  "package sample\n\n//extern prose disguised as directive\nfunc f() {}\n",
		},
		{
			name: "unchecked_line_directive",
			src:  "package sample\n\n//line fake.go:1\nfunc f() {}\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkGoComments("sample.go", []byte(tc.src)); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestCheckGoTree(t *testing.T) {
	dir := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		full := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("pkg/clean.go", "package pkg\n\nfunc Ok() {}\n")
	write("pkg/clean_test.go", "//go:build integration\n\npackage pkg\n")
	write(".hidden/ignored.go", "package ignored\n\n// comment inside hidden dir\n")
	write("vendor/ignored.go", "package ignored\n\n// comment inside vendor dir\n")

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })

	if err := checkGoTree(root); err != nil {
		t.Fatalf("clean tree rejected: %v", err)
	}

	write("pkg/clean.go", "package pkg\n\n// Doc comment not allowed.\nfunc Ok() {}\n")
	err = checkGoTree(root)
	if err == nil || !strings.Contains(err.Error(), "pkg/clean.go:3: non-directive comment not allowed in handwritten Go") {
		t.Fatalf("checkGoTree() = %v, want comment rejection for pkg/clean.go:3", err)
	}
}
