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

func validateUp(data []byte) (string, bool) {
	var up, down, concurrent, block bool
	var body strings.Builder
	var sections []string
	for line := range bytes.Lines(data) {
		text := strings.TrimSpace(string(line))
		if strings.HasPrefix(text, "--") && strings.Contains(strings.ToLower(text), "+goose") {
			if !bytes.HasPrefix(line, []byte("--")) {
				return "", false
			}
			switch text {
			case "-- +goose Up":
				if up {
					return "", false
				}
				up = true
			case "-- +goose Down":
				if !up || down || block {
					return "", false
				}
				sections = append(sections, body.String())
				body.Reset()
				down = true
			case "-- +goose NO TRANSACTION":
				if up || concurrent {
					return "", false
				}
				concurrent = true
			case "-- +goose StatementBegin", "-- +goose StatementEnd":
				if !up || concurrent || block == strings.HasSuffix(text, "Begin") {
					return "", false
				}
				block = !block
				if !block && !down {
					sections = append(sections, body.String())
					body.Reset()
				}
			default:
				return "", false
			}
			continue
		}
		if !up && (text == "" || strings.HasPrefix(text, "--")) {
			continue
		}
		if !up || strings.Contains(strings.ToLower(text), "+goose") {
			return "", false
		}
		body.Write(line)
	}
	if !up || block {
		return "", false
	}
	if !down {
		sections = append(sections, body.String())
	} else if _, ok := unquotedSQL(body.String()); !ok {
		return "", false
	}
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

func unquotedSQL(sql string) (string, bool) {
	var out strings.Builder
	identifier := func(c byte) bool {
		return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c >= 128
	}
	for i := 0; i < len(sql); {
		c := sql[i]
		switch {
		case strings.HasPrefix(sql[i:], "/*"):
			return "", false
		case strings.HasPrefix(sql[i:], "--"):
			for i < len(sql) && sql[i] != '\n' && sql[i] != '\r' {
				i++
			}
			continue
		case c == '$' && (i == 0 || !identifier(sql[i-1])):
			if tag := dollarQuote.FindString(sql[i:]); tag != "" {
				i += len(tag)
				n := strings.Index(sql[i:], tag)
				if n < 0 {
					return "", false
				}
				i += n + len(tag)
				out.WriteByte('?')
				continue
			}
		case c == '\'' || c == '"':
			escape := c == '\'' && i > 0 && (sql[i-1] == 'e' || sql[i-1] == 'E') && (i == 1 || !identifier(sql[i-2]))
			for i++; ; i++ {
				if i >= len(sql) {
					return "", false
				}
				if escape && sql[i] == '\\' {
					i++
				} else if sql[i] == c {
					if i+1 == len(sql) || sql[i+1] != c {
						break
					}
					i++
				}
			}
			c = '?'
		}
		out.WriteByte(c)
		i++
	}
	return strings.TrimSpace(out.String()), true
}
