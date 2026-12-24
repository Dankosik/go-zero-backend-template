package contract_test

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v2"
)

type dashboard struct {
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

func readDashboard(t *testing.T) dashboard {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "operations", "observability", "grafana-application-diagnostics.json"))
	if err != nil {
		t.Fatal(err)
	}
	var dash dashboard
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatal(err)
	}
	return dash
}

func checkPrivateLabels(t *testing.T, name, expr string) {
	t.Helper()
	for _, field := range []string{"user_id", "payment_id", "delivery_id", "order_id", "reservation_id", "event_id", "email", "token", "op_ref"} {
		if strings.Contains(strings.ToLower(expr), field) {
			t.Errorf("%s references private field %q", name, field)
		}
	}
}

func TestOperationsArtifactsContract(t *testing.T) {
	root := filepath.Join("..", "..")

	t.Run("grafana_dashboard", func(t *testing.T) {
		dash := readDashboard(t)
		if dash.UID == "" || dash.Title == "" || dash.SchemaVersion <= 0 {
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
		panelIDs := map[int]bool{}
		for _, p := range dash.Panels {
			if p.Type == "row" || p.Type == "text" {
				continue
			}
			if p.ID == 0 || panelIDs[p.ID] {
				t.Errorf("missing or duplicate panel ID %d (%s)", p.ID, p.Title)
			}
			panelIDs[p.ID] = true
			if p.Datasource.Type != "prometheus" || p.Datasource.UID != "${datasource}" {
				t.Errorf("panel %d (%s) must bind to ${datasource}, got %+v", p.ID, p.Title, p.Datasource)
			}
			if len(p.Targets) == 0 {
				t.Errorf("panel %d (%s) has no PromQL targets", p.ID, p.Title)
			}
			refs := map[string]bool{}
			for _, tgt := range p.Targets {
				if tgt.RefID == "" || refs[tgt.RefID] {
					t.Errorf("missing or duplicate refId %q on panel %d", tgt.RefID, p.ID)
				}
				refs[tgt.RefID] = true
				if !strings.Contains(tgt.Expr, `job=~"$job"`) {
					t.Errorf("panel %d/%s missing job=~\"$job\" filter: %s", p.ID, tgt.RefID, tgt.Expr)
				}
				checkPrivateLabels(t, p.Title+"/"+tgt.RefID, tgt.Expr)
			}
		}
		if len(panelIDs) == 0 {
			t.Fatal("dashboard has no query panels")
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
		tests, err := os.ReadFile(filepath.Join(root, "docs", "operations", "observability", "prometheus-rules-test.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var suite struct {
			Tests []struct {
				Alerts []struct {
					Name     string `yaml:"alertname"`
					Expected []any  `yaml:"exp_alerts"`
				} `yaml:"alert_rule_test"`
			} `yaml:"tests"`
		}
		if err := yaml.Unmarshal(tests, &suite); err != nil {
			t.Fatal(err)
		}
		firing := map[string]bool{}
		for _, test := range suite.Tests {
			for _, alert := range test.Alerts {
				if len(alert.Expected) != 0 {
					firing[alert.Name] = true
				}
			}
		}
		if len(doc.Groups) != 1 || len(doc.Groups[0].Rules) == 0 {
			t.Fatalf("missing application diagnostics rules: %+v", doc.Groups)
		}
		for _, r := range doc.Groups[0].Rules {
			if !firing[r.Alert] {
				t.Errorf("missing promtool firing case for %s", r.Alert)
			}
			delete(firing, r.Alert)
			if r.Alert == "" || r.Expr == "" || r.Annotations["summary"] == "" || r.Annotations["description"] == "" {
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
			checkPrivateLabels(t, r.Alert, r.Expr)
		}
		for name := range firing {
			t.Errorf("missing rule for promtool case %s", name)
		}
	})
}
