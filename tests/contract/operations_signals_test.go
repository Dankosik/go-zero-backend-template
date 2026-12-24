package contract_test

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v2"
)

var allowedPrometheusMetrics = map[string]bool{
	"http_server_requests_total":           true,
	"http_server_duration_seconds_bucket":  true,
	"http_server_duration_seconds_sum":     true,
	"http_server_duration_seconds_count":   true,
	"access_decisions_total":               true,
	"idempotency_outcomes_total":           true,
	"http_degraded_responses_total":        true,
	"rpc_server_calls_total":               true,
	"rpc_server_duration_seconds_bucket":   true,
	"rpc_server_duration_seconds_sum":      true,
	"rpc_server_duration_seconds_count":    true,
	"rpc_client_calls_total":               true,
	"rpc_client_duration_seconds_bucket":   true,
	"rpc_client_duration_seconds_sum":      true,
	"rpc_client_duration_seconds_count":    true,
	"db_operations_total":                  true,
	"db_operation_duration_seconds_bucket": true,
	"db_operation_duration_seconds_sum":    true,
	"db_operation_duration_seconds_count":  true,
	"db_commit_outcomes_total":             true,
	"db_pool_connections":                  true,
	"db_pool_acquire_canceled_total":       true,
	"db_pool_empty_wait_seconds_total":     true,
	"jobs_attempts_total":                  true,
	"jobs_attempt_duration_seconds_bucket": true,
	"jobs_attempt_duration_seconds_sum":    true,
	"jobs_attempt_duration_seconds_count":  true,
}

var allowedPrometheusLabels = map[string]bool{
	"job":                       true,
	"instance":                  true,
	"le":                        true,
	"http_request_method":       true,
	"http_route":                true,
	"http_response_status_code": true,
	"error_type":                true,
	"caller_kind":               true,
	"access_reason":             true,
	"op_outcome":                true,
	"degraded":                  true,
	"rpc_service":               true,
	"rpc_method":                true,
	"rpc_peer":                  true,
	"rpc_grpc_status_code":      true,
	"rpc_outcome":               true,
	"db_phase":                  true,
	"db_outcome":                true,
	"db_cause":                  true,
	"db_pool_role":              true,
	"state":                     true,
	"job_queue":                 true,
	"job_kind":                  true,
	"job_outcome":               true,
	"job_exhausted":             true,
}

var (
	metricSelectorPattern = regexp.MustCompile(`\b([a-z][a-z0-9_]*)\s*\{([^}]*)\}`)
	labelKeyPattern       = regexp.MustCompile(`\b([a-z][a-z0-9_]*)\s*=~?`)
	byClausePattern       = regexp.MustCompile(`\bby\s*\(([^)]*)\)`)
	forbiddenIDLabels     = []string{"user_id", "payment_id", "delivery_id", "order_id", "reservation_id", "event_id", "email", "token", "op_ref"}
)

func checkPromQLExpression(t *testing.T, source, expr string) {
	t.Helper()
	lower := strings.ToLower(expr)
	for _, forbidden := range forbiddenIDLabels {
		if strings.Contains(lower, forbidden) {
			t.Errorf("%s references forbidden high-cardinality or private label %q in %q", source, forbidden, expr)
		}
	}
	matches := metricSelectorPattern.FindAllStringSubmatch(expr, -1)
	if len(matches) == 0 {
		t.Errorf("%s contains no metric selector: %q", source, expr)
		return
	}
	for _, m := range matches {
		metricName, labelBlock := m[1], m[2]
		if !allowedPrometheusMetrics[metricName] {
			t.Errorf("%s references unemitted metric %q", source, metricName)
		}
		for _, lm := range labelKeyPattern.FindAllStringSubmatch(labelBlock, -1) {
			if !allowedPrometheusLabels[lm[1]] {
				t.Errorf("%s references unknown Prometheus label %q on %s", source, lm[1], metricName)
			}
		}
	}
	for _, bm := range byClausePattern.FindAllStringSubmatch(expr, -1) {
		for raw := range strings.SplitSeq(bm[1], ",") {
			label := strings.TrimSpace(raw)
			if label != "" && !allowedPrometheusLabels[label] {
				t.Errorf("%s groups by unknown Prometheus label %q", source, label)
			}
		}
	}
}

func TestOperationsArtifactsContract(t *testing.T) {
	root := filepath.Join("..", "..")

	t.Run("grafana_dashboard", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(root, "docs", "operations", "observability", "grafana-application-diagnostics.json"))
		if err != nil {
			t.Fatal(err)
		}
		var dash struct {
			UID           string `json:"uid"`
			Title         string `json:"title"`
			SchemaVersion int    `json:"schemaVersion"`
			Templating    struct {
				List []struct {
					Name string `json:"name"`
					Type string `json:"type"`
				} `json:"list"`
			} `json:"templating"`
			Panels []struct {
				ID         int    `json:"id"`
				Title      string `json:"title"`
				Type       string `json:"type"`
				Datasource struct {
					Type string `json:"type"`
					UID  string `json:"uid"`
				} `json:"datasource"`
				Targets []struct {
					RefID string `json:"refId"`
					Expr  string `json:"expr"`
				} `json:"targets"`
			} `json:"panels"`
		}
		if err := json.Unmarshal(raw, &dash); err != nil {
			t.Fatal(err)
		}
		if dash.UID == "" || dash.Title == "" || dash.SchemaVersion < 39 {
			t.Fatalf("unexpected dashboard metadata: uid=%q title=%q schema=%d", dash.UID, dash.Title, dash.SchemaVersion)
		}
		var hasDatasourceVar, hasJobVar bool
		for _, v := range dash.Templating.List {
			if v.Name == "datasource" && v.Type == "datasource" {
				hasDatasourceVar = true
			}
			if v.Name == "job" && v.Type == "query" {
				hasJobVar = true
			}
		}
		if !hasDatasourceVar || !hasJobVar {
			t.Fatalf("dashboard missing required template variables: datasource=%v job=%v", hasDatasourceVar, hasJobVar)
		}
		var queryCount int
		for _, p := range dash.Panels {
			if p.Type == "row" || p.Type == "text" {
				continue
			}
			if p.Datasource.Type != "prometheus" || p.Datasource.UID != "${datasource}" {
				t.Errorf("panel %d (%s) must bind to ${datasource}, got %+v", p.ID, p.Title, p.Datasource)
			}
			if len(p.Targets) == 0 {
				t.Errorf("panel %d (%s) has no PromQL targets", p.ID, p.Title)
			}
			for _, tgt := range p.Targets {
				queryCount++
				if !strings.Contains(tgt.Expr, `job=~"$job"`) {
					t.Errorf("panel %d/%s missing job=~\"$job\" filter: %s", p.ID, tgt.RefID, tgt.Expr)
				}
				checkPromQLExpression(t, p.Title+"/"+tgt.RefID, tgt.Expr)
			}
		}
		if queryCount < 20 {
			t.Fatalf("expected at least 20 verified PromQL panel queries, got %d", queryCount)
		}
	})

	t.Run("prometheus_rules", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(root, "docs", "operations", "observability", "prometheus-rules.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Groups []struct {
				Name  string `yaml:"name"`
				Rules []struct {
					Alert       string            `yaml:"alert"`
					Expr        string            `yaml:"expr"`
					For         string            `yaml:"for"`
					Labels      map[string]string `yaml:"labels"`
					Annotations map[string]string `yaml:"annotations"`
				} `yaml:"rules"`
			} `yaml:"groups"`
		}
		if err := yaml.UnmarshalStrict(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if len(doc.Groups) != 1 || len(doc.Groups[0].Rules) < 12 {
			t.Fatalf("unexpected Prometheus rule group count: %+v", doc.Groups)
		}
		for _, r := range doc.Groups[0].Rules {
			if r.Alert == "" || r.Annotations["summary"] == "" || r.Annotations["description"] == "" {
				t.Errorf("rule %q missing required metadata", r.Alert)
			}
			runbookPath, _, _ := strings.Cut(r.Annotations["runbook_section"], "#")
			if runbookPath == "" {
				t.Errorf("rule %q missing runbook_section", r.Alert)
			} else if _, err := os.Stat(filepath.Join(root, runbookPath)); err != nil {
				t.Errorf("rule %q references missing runbook %q: %v", r.Alert, runbookPath, err)
			}
			if r.Labels["tuning_required"] == "product" && r.For == "" {
				t.Errorf("product-tunable rule %q must declare a starting for duration", r.Alert)
			}
			checkPromQLExpression(t, r.Alert, r.Expr)
		}
	})

	t.Run("readonly_diagnostic_sql", func(t *testing.T) {
		sqlFiles, err := filepath.Glob(filepath.Join(root, "docs", "operations", "sql", "*.sql"))
		if err != nil {
			t.Fatal(err)
		}
		if len(sqlFiles) < 7 {
			t.Fatalf("expected at least 7 diagnostic SQL files, got %d", len(sqlFiles))
		}
		writeVerb := regexp.MustCompile(`(?i)\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|GRANT|REVOKE|COPY)\b`)
		forbiddenProjection := regexp.MustCompile(`(?i)\b(payment_token|original_headers|original_payload|password)\b`)
		for _, file := range sqlFiles {
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var codeLines []string
			for line := range strings.Lines(string(data)) {
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "--") {
					continue
				}
				codeLines = append(codeLines, trimmed)
			}
			body := strings.Join(codeLines, "\n")
			if !strings.Contains(strings.ToUpper(body), "SELECT") {
				t.Errorf("%s contains no SELECT statement", file)
			}
			if match := writeVerb.FindString(body); match != "" {
				t.Errorf("%s contains mutating SQL keyword %q", file, match)
			}
			if match := forbiddenProjection.FindString(body); match != "" {
				t.Errorf("%s references sensitive column %q in query body", file, match)
			}
		}
	})
}
