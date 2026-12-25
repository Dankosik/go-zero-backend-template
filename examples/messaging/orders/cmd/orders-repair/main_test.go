package main

import (
	"errors"
	"flag"
	"io"
	"os"
	"strings"
	"testing"
)

func captureStdio(t *testing.T, fn func()) (stdout, stderr string) {
	t.Helper()
	origOut, origErr := os.Stdout, os.Stderr
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = outR.Close()
		_ = outW.Close()
		t.Fatal(err)
	}
	os.Stdout, os.Stderr = outW, errW
	defer func() {
		os.Stdout, os.Stderr = origOut, origErr
	}()
	fn()
	os.Stdout, os.Stderr = origOut, origErr
	_ = outW.Close()
	_ = errW.Close()
	outBytes, err := io.ReadAll(outR)
	_ = outR.Close()
	if err != nil {
		t.Fatal(err)
	}
	errBytes, err := io.ReadAll(errR)
	_ = errR.Close()
	if err != nil {
		t.Fatal(err)
	}
	return string(outBytes), string(errBytes)
}

func TestParseConfigFlag(t *testing.T) {
	const marker = "private-flag-marker"

	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"short_flag", []string{"-f", "repair.yaml"}, "repair.yaml"},
		{"short_equals", []string{"-f=repair.yaml"}, "repair.yaml"},
		{"double_dash_equals", []string{"--f=repair.yaml"}, "repair.yaml"},
	} {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			var (
				got string
				err error
			)
			stdout, stderr := captureStdio(t, func() {
				got, err = parseConfigFlag(tc.args)
			})
			if err != nil || got != tc.want || stdout != "" || stderr != "" {
				t.Fatalf("parseConfigFlag(%v) = (%q, %v) stdout=%q stderr=%q, want %q", tc.args, got, err, stdout, stderr, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name string
		args []string
	}{
		{"missing", nil},
		{"empty_slice", []string{}},
		{"missing_value", []string{"-f"}},
		{"blank_empty", []string{"-f", ""}},
		{"blank_spaces", []string{"-f", "   "}},
		{"blank_equals", []string{"-f="}},
		{"blank_then_valid", []string{"-f=", "-f", "repair.yaml"}},
		{"duplicate", []string{"-f", "first.yaml", "-f", "second.yaml"}},
		{"duplicate_mixed", []string{"-f", "first.yaml", "--f=" + marker}},
		{"unknown_flag", []string{"-" + marker}},
		{"unknown_flag_after_valid", []string{"-f", "repair.yaml", "-" + marker}},
		{"help_short", []string{"-h"}},
		{"help_long", []string{"--help"}},
		{"help_after_valid", []string{"-f", "repair.yaml", "-h"}},
		{"trailing_arg", []string{"-f", "repair.yaml", marker}},
		{"trailing_after_double_dash", []string{"-f", "repair.yaml", "--", marker}},
		{"positional_only", []string{marker}},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			var (
				got string
				err error
			)
			stdout, stderr := captureStdio(t, func() {
				got, err = parseConfigFlag(tc.args)
			})
			if got != "" || !errors.Is(err, errInvalidConfigFlag) || errors.Is(err, flag.ErrHelp) {
				t.Fatalf("parseConfigFlag(%v) = (%q, %v), want empty and errInvalidConfigFlag", tc.args, got, err)
			}
			if stdout != "" || stderr != "" {
				t.Fatalf("parseConfigFlag(%v) leaked output stdout=%q stderr=%q", tc.args, stdout, stderr)
			}
			if strings.Contains(err.Error(), marker) || strings.Contains(err.Error(), "Usage") || strings.Contains(err.Error(), "help") {
				t.Fatalf("parseConfigFlag(%v) leaked raw flag text in error %q", tc.args, err.Error())
			}
		})
	}
}
