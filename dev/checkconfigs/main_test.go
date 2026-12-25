package main

import "testing"

func TestCheckYAML(t *testing.T) {
	if err := checkYAML("ok.yaml", []byte("key: value\n")); err != nil {
		t.Fatalf("valid YAML rejected: %v", err)
	}
	if err := checkYAML("empty.yaml", []byte("")); err == nil {
		t.Fatal("empty YAML file accepted")
	}
	if err := checkYAML("null.yaml", []byte("null\n")); err == nil {
		t.Fatal("null YAML document accepted")
	}
	if err := checkYAML("dup.yaml", []byte("a: 1\na: 2\n")); err == nil {
		t.Fatal("duplicate YAML key accepted")
	}
	if err := checkYAML("nested-dup.yaml", []byte("outer:\n  a: 1\n  a: 2\n")); err == nil {
		t.Fatal("nested duplicate YAML key accepted")
	}
	if err := checkYAML("tab.yaml", []byte("a:\n\tb: 1\n")); err == nil {
		t.Fatal("tab in YAML accepted")
	}
	if err := checkYAML("multi.yaml", []byte("a: 1\n---\nb: 2\n")); err == nil {
		t.Fatal("second YAML document accepted")
	}
}

func TestCheckJSON(t *testing.T) {
	if err := checkJSON("ok.json", []byte("{\"a\":1}\n")); err != nil {
		t.Fatalf("valid JSON rejected: %v", err)
	}
	if err := checkJSON("dup.json", []byte("{\"a\":1,\"a\":2}\n")); err == nil {
		t.Fatal("duplicate JSON key accepted")
	}
	if err := checkJSON("trailing.json", []byte("{\"a\":1}{\"b\":2}\n")); err == nil {
		t.Fatal("trailing JSON document accepted")
	}
	if err := checkJSON(".github/renovate.json", []byte("{}\n")); err == nil {
		t.Fatal("empty renovate config accepted")
	}
}
