package mailtemplate

import (
	"errors"
	"strings"
	"testing"
	"testing/fstest"
)

func TestTemplateRenderingAndSafety(t *testing.T) {
	set := New()
	fsys := fstest.MapFS{
		"invite.v1.subject.txt": {Data: []byte("Invitation {{.Room}}\n")},
		"invite.v1.txt":         {Data: []byte("Room: {{.Room}} ({{.ID}})")},
		"invite.v1.html":        {Data: []byte("<p>Room: {{.Room}} ({{.ID}})</p>")},
	}
	if err := set.AddFS(fsys, "invite", 1, Files{
		Subject: "invite.v1.subject.txt",
		Text:    "invite.v1.txt",
		HTML:    "invite.v1.html",
	}); err != nil {
		t.Fatal(err)
	}
	if err := set.Add("invite", 1, Parts{Subject: "dup", Text: "dup", HTML: "dup"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate registration returned %v, want ErrInvalid", err)
	}
	if err := set.Add("invite", 2, Parts{
		Subject: "V2 {{.Room}}",
		Text:    "V2 {{.Room}}",
		HTML:    "<p>V2 {{.Room}}</p>",
	}); err != nil {
		t.Fatal(err)
	}
	out, err := set.Render("invite", 1, map[string]string{
		"Room": `<script>alert("x")</script>`,
		"ID":   "abc",
	})
	if err != nil {
		t.Fatalf("render failed: %v", err)
	}
	if strings.Contains(out.HTML, "<script>") || !strings.Contains(out.HTML, "&lt;script&gt;") {
		t.Fatalf("HTML was not escaped: %q", out.HTML)
	}
	if !strings.Contains(out.Text, `<script>alert("x")</script>`) {
		t.Fatalf("unexpected plain text: %q", out.Text)
	}
	v2, err := set.Render("invite", 2, map[string]string{"Room": "R1"})
	if err != nil || v2.Subject != "V2 R1" {
		t.Fatalf("v2 render got %+v, %v", v2, err)
	}
	if _, err := set.Render("invite", 3, map[string]string{"Room": "R1"}); !errors.Is(err, ErrUnknown) {
		t.Fatalf("unknown version returned %v, want ErrUnknown", err)
	}
	if _, err := set.Render("invite", 1, map[string]string{"Room": "R1"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing key returned %v, want ErrInvalid", err)
	}
	if _, err := set.Render("invite", 1, map[string]string{"Room": "Bad\r\nBcc: evil@example.test", "ID": "abc"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("CRLF subject returned %v, want ErrInvalid", err)
	}
	if _, err := set.Render("invite", 2, map[string]string{"Room": "hall\x1bB"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("control in subject returned %v, want ErrInvalid", err)
	}
	if _, err := set.Render("invite", 2, map[string]string{"Room": strings.Repeat("a", MaxBodyBytes)}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized body returned %v, want ErrInvalid", err)
	}
}
