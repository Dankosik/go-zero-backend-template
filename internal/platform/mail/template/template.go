package mailtemplate

import (
	"bytes"
	"errors"
	htmltmpl "html/template"
	"io/fs"
	"strings"
	texttmpl "text/template"
	"unicode/utf8"
)

const (
	MaxSubjectBytes = 256
	MaxBodyBytes    = 256 << 10
)

var (
	ErrUnknown = errors.New("mail_template_unknown")
	ErrInvalid = errors.New("mail_template_invalid")
)

type Rendered struct {
	Subject string
	Text    string
	HTML    string
}

type key struct {
	name    string
	version int64
}

type entry struct {
	subject *texttmpl.Template
	text    *texttmpl.Template
	html    *htmltmpl.Template
}

type Set struct {
	entries map[key]entry
}

func New() *Set {
	return &Set{entries: make(map[key]entry)}
}

type Parts struct {
	Subject string
	Text    string
	HTML    string
}

type Files struct {
	Subject string
	Text    string
	HTML    string
}

func (s *Set) Add(name string, version int64, src Parts) error {
	if s == nil || name == "" || version < 1 {
		return ErrInvalid
	}
	if s.entries == nil {
		s.entries = make(map[key]entry)
	}
	k := key{name: name, version: version}
	if _, exists := s.entries[k]; exists {
		return ErrInvalid
	}
	subj, err := texttmpl.New(name + ".subject").Option("missingkey=error").Parse(src.Subject)
	if err != nil {
		return err
	}
	txt, err := texttmpl.New(name + ".text").Option("missingkey=error").Parse(src.Text)
	if err != nil {
		return err
	}
	htm, err := htmltmpl.New(name + ".html").Option("missingkey=error").Parse(src.HTML)
	if err != nil {
		return err
	}
	s.entries[k] = entry{subject: subj, text: txt, html: htm}
	return nil
}

func (s *Set) AddFS(fsys fs.FS, name string, version int64, paths Files) error {
	if fsys == nil {
		return ErrInvalid
	}
	subj, err := fs.ReadFile(fsys, paths.Subject)
	if err != nil {
		return err
	}
	txt, err := fs.ReadFile(fsys, paths.Text)
	if err != nil {
		return err
	}
	htm, err := fs.ReadFile(fsys, paths.HTML)
	if err != nil {
		return err
	}
	return s.Add(name, version, Parts{Subject: string(subj), Text: string(txt), HTML: string(htm)})
}

func (s *Set) Render(name string, version int64, data any) (Rendered, error) {
	if s == nil || s.entries == nil {
		return Rendered{}, ErrUnknown
	}
	e, ok := s.entries[key{name: name, version: version}]
	if !ok {
		return Rendered{}, ErrUnknown
	}
	var subjBuf, textBuf, htmlBuf bytes.Buffer
	if err := e.subject.Execute(&subjBuf, data); err != nil {
		return Rendered{}, ErrInvalid
	}
	if err := e.text.Execute(&textBuf, data); err != nil {
		return Rendered{}, ErrInvalid
	}
	if err := e.html.Execute(&htmlBuf, data); err != nil {
		return Rendered{}, ErrInvalid
	}
	return Rendered{
		Subject: subjBuf.String(),
		Text:    textBuf.String(),
		HTML:    htmlBuf.String(),
	}.Normalize()
}

func (r Rendered) Normalize() (Rendered, error) {
	subject := strings.TrimSpace(r.Subject)
	text := strings.TrimSpace(r.Text)
	html := strings.TrimSpace(r.HTML)
	if !validSubject(subject) || text == "" || html == "" ||
		!utf8.ValidString(text) || !utf8.ValidString(html) ||
		len(text)+len(html) > MaxBodyBytes {
		return Rendered{}, ErrInvalid
	}
	return Rendered{Subject: subject, Text: text, HTML: html}, nil
}

func validSubject(s string) bool {
	return s != "" && len(s) <= MaxSubjectBytes && utf8.ValidString(s) && !strings.ContainsAny(s, "\r\n\x00")
}
