package migrate

import (
	"bytes"
	"regexp"
	"strings"
)

var (
	forbiddenSQL = regexp.MustCompile(`(?i)(^|;)\s*(begin|commit|end|rollback|abort|start\s+transaction|prepare\s+transaction|savepoint|release|set\s+transaction|drop\s+index|reindex|create\s+(?:unique\s+)?index\s+concurrently)\b`)
	indexSQL     = regexp.MustCompile(`(?is)^create\s+(?:unique\s+)?index\s+concurrently\s+(?:if\s+not\s+exists\s+)?([a-z][a-z0-9_]{0,62})\s+on\s+app\.[a-z][a-z0-9_]*\s*[^;]+;\s*$`)
	dollarQuote  = regexp.MustCompile(`^\$(?:[a-zA-Z_\x{80}-\x{10FFFF}][a-zA-Z_0-9\x{80}-\x{10FFFF}]*)?\$`)
)

type gooseState struct {
	up         bool
	down       bool
	concurrent bool
	block      bool
	body       strings.Builder
	sections   []string
}

func (s *gooseState) applyDirective(line []byte, text string) bool {
	if !bytes.HasPrefix(line, []byte("--")) {
		return false
	}
	switch text {
	case "-- +goose Up":
		if s.up {
			return false
		}
		s.up = true
	case "-- +goose Down":
		if !s.up || s.down || s.block {
			return false
		}
		s.sections = append(s.sections, s.body.String())
		s.body.Reset()
		s.down = true
	case "-- +goose NO TRANSACTION":
		if s.up || s.concurrent {
			return false
		}
		s.concurrent = true
	case "-- +goose StatementBegin":
		if !s.up || s.concurrent || s.block {
			return false
		}
		s.block = true
	case "-- +goose StatementEnd":
		if !s.up || s.concurrent || !s.block {
			return false
		}
		s.block = false
		if !s.down {
			s.sections = append(s.sections, s.body.String())
			s.body.Reset()
		}
	default:
		return false
	}
	return true
}

func validateUp(data []byte) (string, bool) {
	var state gooseState
	for line := range bytes.Lines(data) {
		text := strings.TrimSpace(string(line))
		hasGoose := strings.Contains(strings.ToLower(text), "+goose")
		if strings.HasPrefix(text, "--") && hasGoose {
			if !state.applyDirective(line, text) {
				return "", false
			}
			continue
		}
		if !state.up && (text == "" || strings.HasPrefix(text, "--")) {
			continue
		}
		if !state.up || hasGoose {
			return "", false
		}
		state.body.Write(line)
	}
	if !state.up || state.block {
		return "", false
	}
	if !state.down {
		state.sections = append(state.sections, state.body.String())
	} else if _, ok := unquotedSQL(state.body.String()); !ok {
		return "", false
	}
	return validateSections(state.sections, state.concurrent)
}

func validateSections(sections []string, concurrent bool) (string, bool) {
	var nonempty bool
	for _, section := range sections {
		sql, ok := unquotedSQL(section)
		if !ok {
			return "", false
		}
		if sql == "" {
			continue
		}
		if concurrent {
			m := indexSQL.FindStringSubmatch(sql)
			if m == nil {
				return "", false
			}
			return "app." + strings.ToLower(m[1]), true
		}
		if !strings.HasSuffix(sql, ";") || strings.Trim(sql, "; \t\r\n") == "" || forbiddenSQL.MatchString(sql) {
			return "", false
		}
		nonempty = true
	}
	return "", nonempty
}

func isSQLIdentByte(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c >= 128
}

func scanDollarQuote(sql string, i int) (next int, matched, ok bool) {
	if i > 0 && isSQLIdentByte(sql[i-1]) {
		return i, false, true
	}
	tag := dollarQuote.FindString(sql[i:])
	if tag == "" {
		return i, false, true
	}
	start := i + len(tag)
	n := strings.Index(sql[start:], tag)
	if n < 0 {
		return 0, false, false
	}
	return start + n + len(tag), true, true
}

func scanQuotedLiteral(sql string, i int) (int, bool) {
	c := sql[i]
	escape := c == '\'' && i > 0 && (sql[i-1] == 'e' || sql[i-1] == 'E') && (i == 1 || !isSQLIdentByte(sql[i-2]))
	for i++; ; i++ {
		if i >= len(sql) {
			return 0, false
		}
		if escape && sql[i] == '\\' {
			i++
			continue
		}
		if sql[i] == c {
			if i+1 == len(sql) || sql[i+1] != c {
				return i + 1, true
			}
			i++
		}
	}
}

func unquotedSQL(sql string) (string, bool) {
	var out strings.Builder
	for i := 0; i < len(sql); {
		c := sql[i]
		switch {
		case strings.HasPrefix(sql[i:], "/*"):
			return "", false
		case strings.HasPrefix(sql[i:], "--"):
			if nl := strings.IndexAny(sql[i:], "\r\n"); nl >= 0 {
				i += nl
			} else {
				i = len(sql)
			}
			continue
		case c == '$':
			next, matched, ok := scanDollarQuote(sql, i)
			if !ok {
				return "", false
			}
			if matched {
				out.WriteByte('?')
				i = next
				continue
			}
		case c == '\'' || c == '"':
			next, ok := scanQuotedLiteral(sql, i)
			if !ok {
				return "", false
			}
			out.WriteByte('?')
			i = next
			continue
		}
		out.WriteByte(c)
		i++
	}
	return strings.TrimSpace(out.String()), true
}
