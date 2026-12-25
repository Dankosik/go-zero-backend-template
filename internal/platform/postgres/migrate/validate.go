package migrate

import (
	"bytes"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
	pgquery "github.com/wasilibs/go-pgquery"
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
	if bytes.IndexByte(data, 0) >= 0 {
		return "", false
	}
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
	} else if _, ok := scanSQLTokens(state.body.String()); !ok {
		return "", false
	}
	return validateSections(state.sections, state.concurrent)
}

func validateSections(sections []string, concurrent bool) (string, bool) {
	var nonempty bool
	var index string
	for _, section := range sections {
		tokens, ok := scanSQLTokens(section)
		if !ok {
			return "", false
		}
		if len(tokens) == 0 {
			continue
		}
		if tokens[len(tokens)-1].GetToken() != pg_query.Token_ASCII_59 {
			return "", false
		}
		if concurrent {
			if nonempty {
				return "", false
			}
			idx, ok := validateConcurrentIndex(section)
			if !ok {
				return "", false
			}
			index = idx
			nonempty = true
			continue
		}
		if !validateOrdinarySection(section, tokens) {
			return "", false
		}
		nonempty = true
	}
	return index, nonempty
}

func scanSQLTokens(sql string) ([]*pg_query.ScanToken, bool) {
	res, err := pgquery.Scan(sql)
	if err != nil {
		return nil, false
	}
	raw := res.GetTokens()
	tokens := make([]*pg_query.ScanToken, 0, len(raw))
	for _, tok := range raw {
		switch tok.GetToken() {
		case pg_query.Token_SQL_COMMENT:
			continue
		case pg_query.Token_C_COMMENT:
			return nil, false
		default:
			tokens = append(tokens, tok)
		}
	}
	return tokens, true
}

func validateConcurrentIndex(sql string) (string, bool) {
	tree, err := pgquery.Parse(sql)
	if err != nil || len(tree.GetStmts()) != 1 {
		return "", false
	}
	idx := tree.GetStmts()[0].GetStmt().GetIndexStmt()
	rel := idx.GetRelation()
	if !idx.GetConcurrent() || rel.GetCatalogname() != "" || rel.GetSchemaname() != "app" || rel.GetRelname() == "" {
		return "", false
	}
	return formatAppIndex(idx.GetIdxname())
}

func formatAppIndex(name string) (string, bool) {
	if name == "" {
		return "", false
	}
	if isSimpleSQLIdent(name) {
		return "app." + name, true
	}
	return `app."` + strings.ReplaceAll(name, `"`, `""`) + `"`, true
}

func isSimpleSQLIdent(name string) bool {
	if name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

func validateOrdinarySection(sql string, tokens []*pg_query.ScanToken) bool {
	var hasStmt bool
	start := 0
	for i, tok := range tokens {
		if tok.GetToken() != pg_query.Token_ASCII_59 {
			continue
		}
		if i > start {
			if forbiddenStatement(sql, tokens[start:i]) {
				return false
			}
			hasStmt = true
		}
		start = i + 1
	}
	return hasStmt
}

func forbiddenStatement(sql string, stmt []*pg_query.ScanToken) bool {
	switch stmt[0].GetToken() {
	case pg_query.Token_BEGIN_P,
		pg_query.Token_START,
		pg_query.Token_COMMIT,
		pg_query.Token_END_P,
		pg_query.Token_ROLLBACK,
		pg_query.Token_ABORT_P,
		pg_query.Token_SAVEPOINT,
		pg_query.Token_RELEASE,
		pg_query.Token_REINDEX:
		return true
	case pg_query.Token_PREPARE:
		return len(stmt) > 1 && stmt[1].GetToken() == pg_query.Token_TRANSACTION
	case pg_query.Token_DROP:
		return len(stmt) > 1 && stmt[1].GetToken() == pg_query.Token_INDEX
	case pg_query.Token_CREATE:
		return forbiddenCreate(stmt)
	case pg_query.Token_SET:
		return forbiddenSet(sql, stmt)
	case pg_query.Token_RESET:
		return forbiddenReset(sql, stmt)
	default:
		return false
	}
}

func forbiddenCreate(stmt []*pg_query.ScanToken) bool {
	if isConcurrentIndexStart(stmt) {
		return true
	}
	if len(stmt) < 2 || stmt[1].GetToken() != pg_query.Token_SCHEMA {
		return false
	}
	for i := 2; i < len(stmt); i++ {
		if stmt[i].GetToken() == pg_query.Token_CREATE && isConcurrentIndexStart(stmt[i:]) {
			return true
		}
	}
	return false
}

func isConcurrentIndexStart(stmt []*pg_query.ScanToken) bool {
	if len(stmt) >= 3 && stmt[1].GetToken() == pg_query.Token_INDEX && stmt[2].GetToken() == pg_query.Token_CONCURRENTLY {
		return true
	}
	return len(stmt) >= 4 && stmt[1].GetToken() == pg_query.Token_UNIQUE && stmt[2].GetToken() == pg_query.Token_INDEX && stmt[3].GetToken() == pg_query.Token_CONCURRENTLY
}

func forbiddenSet(sql string, stmt []*pg_query.ScanToken) bool {
	if len(stmt) < 2 {
		return false
	}
	if stmt[1].GetToken() == pg_query.Token_SESSION && len(stmt) > 2 && stmt[2].GetToken() == pg_query.Token_CHARACTERISTICS {
		return true
	}
	idx := 1
	if stmt[idx].GetToken() == pg_query.Token_LOCAL || stmt[idx].GetToken() == pg_query.Token_SESSION {
		idx++
	}
	if idx >= len(stmt) {
		return false
	}
	if stmt[idx].GetToken() == pg_query.Token_TRANSACTION {
		return true
	}
	return forbiddenTransactionGUC(sql, stmt[idx])
}

func forbiddenReset(sql string, stmt []*pg_query.ScanToken) bool {
	if len(stmt) < 2 {
		return false
	}
	if stmt[1].GetToken() == pg_query.Token_ALL {
		return true
	}
	return forbiddenTransactionGUC(sql, stmt[1])
}

func forbiddenTransactionGUC(sql string, tok *pg_query.ScanToken) bool {
	if tok.GetToken() == pg_query.Token_UIDENT {
		return true
	}
	start, end := int(tok.GetStart()), int(tok.GetEnd())
	if start < 0 || end < start || end > len(sql) {
		return true
	}
	name := sql[start:end]
	if len(name) >= 2 && name[0] == '"' && name[len(name)-1] == '"' {
		name = strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	switch strings.ToLower(name) {
	case "transaction_isolation",
		"transaction_read_only",
		"transaction_deferrable",
		"default_transaction_isolation",
		"default_transaction_read_only",
		"default_transaction_deferrable":
		return true
	default:
		return false
	}
}
