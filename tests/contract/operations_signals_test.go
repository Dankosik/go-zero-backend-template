package contract_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/VictoriaMetrics/metricsql"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/yuin/goldmark"
	mdast "github.com/yuin/goldmark/ast"
	mdtext "github.com/yuin/goldmark/text"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.yaml.in/yaml/v2"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

type dashboard struct {
	UID           string `json:"uid"`
	Title         string `json:"title"`
	SchemaVersion int    `json:"schemaVersion"`
	Templating    struct {
		List []struct {
			Name       string `json:"name"`
			Type       string `json:"type"`
			Definition string `json:"definition"`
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
			RefID        string `json:"refId"`
			Expr         string `json:"expr"`
			LegendFormat string `json:"legendFormat"`
		} `json:"targets"`
	} `json:"panels"`
}

type prometheusRulesDoc struct {
	Groups []struct {
		Name  string               `yaml:"name"`
		Rules []prometheusRuleSpec `yaml:"rules"`
	} `yaml:"groups"`
}

type prometheusRuleSpec struct {
	Alert       string            `yaml:"alert"`
	Expr        string            `yaml:"expr"`
	For         string            `yaml:"for"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

func readDashboard(t *testing.T, root string) dashboard {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "docs", "operations", "observability", "grafana-application-diagnostics.json"))
	if err != nil {
		t.Fatal(err)
	}
	var dash dashboard
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatal(err)
	}
	return dash
}

func readPrometheusRules(t *testing.T, root string) prometheusRulesDoc {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "docs", "operations", "observability", "prometheus-rules.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc prometheusRulesDoc
	if err := yaml.UnmarshalStrict(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func checkPrivateLabels(t *testing.T, name, expr string) {
	t.Helper()
	for _, field := range []string{"user_id", "payment_id", "delivery_id", "order_id", "reservation_id", "event_id", "email", "token", "op_ref"} {
		if strings.Contains(strings.ToLower(expr), field) {
			t.Errorf("%s references private field %q", name, field)
		}
	}
}

var (
	legendVarPattern = regexp.MustCompile(`\{\{\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\}\}`)
	labelTplPattern  = regexp.MustCompile(`\$labels\.([a-zA-Z_][a-zA-Z0-9_]*)`)
)

func parseMarkdownAnchors(t *testing.T, path string) map[string]bool {
	t.Helper()
	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc := goldmark.DefaultParser().Parse(mdtext.NewReader(src))
	anchors := map[string]bool{}
	seen := map[string]int{}
	err = mdast.Walk(doc, func(n mdast.Node, entering bool) (mdast.WalkStatus, error) {
		if !entering {
			return mdast.WalkContinue, nil
		}
		heading, ok := n.(*mdast.Heading)
		if !ok {
			return mdast.WalkContinue, nil
		}
		var b strings.Builder
		if err := mdast.Walk(heading, func(child mdast.Node, childEntering bool) (mdast.WalkStatus, error) {
			if !childEntering {
				return mdast.WalkContinue, nil
			}
			switch v := child.(type) {
			case *mdast.Text:
				b.Write(v.Value(src))
				if v.SoftLineBreak() || v.HardLineBreak() {
					b.WriteByte(' ')
				}
			case *mdast.String:
				b.Write(v.Value)
			case *mdast.AutoLink:
				b.Write(v.Label(src))
			}
			return mdast.WalkContinue, nil
		}); err != nil {
			return mdast.WalkStop, err
		}
		slug := githubHeadingSlug(b.String())
		if slug != "" {
			if count := seen[slug]; count > 0 {
				anchors[slug+"-"+strconv.Itoa(count)] = true
			} else {
				anchors[slug] = true
			}
			seen[slug]++
		}
		return mdast.WalkSkipChildren, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return anchors
}

func githubHeadingSlug(heading string) string {
	clean := strings.ToLower(strings.TrimSpace(heading))
	var b strings.Builder
	for _, r := range clean {
		switch {
		case unicode.IsLetter(r), unicode.IsDigit(r), r == '_', r == '-':
			b.WriteRune(r)
		case r == ' ':
			b.WriteByte('-')
		}
	}
	return b.String()
}

type promGroupBy struct {
	labels  []string
	metrics map[string]bool
}

type promExprUsage struct {
	metrics       map[string]map[string]bool
	groupByLabels map[string]bool
	groupBys      []promGroupBy
	alertNames    map[string]bool
	nameRegexes   []string
}

func normalizeGrafanaPromQL(expr string) string {
	expr = strings.ReplaceAll(expr, "[$__rate_interval]", "[5m]")
	trimmed := strings.TrimSpace(expr)
	if inner, ok := strings.CutPrefix(trimmed, "label_values("); ok {
		if inner, ok = strings.CutSuffix(inner, ")"); ok {
			if idx := strings.LastIndex(inner, ","); idx >= 0 {
				return strings.TrimSpace(inner[:idx])
			}
		}
	}
	return expr
}

func parsePromQLExpr(t *testing.T, expr string) promExprUsage {
	t.Helper()
	parsed, err := metricsql.Parse(normalizeGrafanaPromQL(expr))
	if err != nil {
		t.Fatalf("parse PromQL %q: %v", expr, err)
	}
	usage := promExprUsage{
		metrics:       map[string]map[string]bool{},
		groupByLabels: map[string]bool{},
		alertNames:    map[string]bool{},
	}
	metricsql.VisitAll(parsed, func(e metricsql.Expr) {
		switch n := e.(type) {
		case *metricsql.MetricExpr:
			for _, group := range n.LabelFilterss {
				var metricName string
				for _, lf := range group {
					if lf.Label != "__name__" {
						continue
					}
					switch {
					case !lf.IsNegative && !lf.IsRegexp:
						metricName = lf.Value
						if usage.metrics[metricName] == nil {
							usage.metrics[metricName] = map[string]bool{}
						}
					case !lf.IsNegative && lf.IsRegexp:
						usage.nameRegexes = append(usage.nameRegexes, lf.Value)
					}
				}
				if metricName == "" {
					continue
				}
				for _, lf := range group {
					if lf.Label == "__name__" {
						continue
					}
					usage.metrics[metricName][lf.Label] = true
					if metricName == "ALERTS" && lf.Label == "alertname" && !lf.IsNegative && !lf.IsRegexp {
						usage.alertNames[lf.Value] = true
					}
				}
			}
		case *metricsql.AggrFuncExpr:
			if !strings.EqualFold(n.Modifier.Op, "by") {
				return
			}
			for _, lbl := range n.Modifier.Args {
				usage.groupByLabels[lbl] = true
			}
			innerMetrics := map[string]bool{}
			for _, arg := range n.Args {
				metricsql.VisitAll(arg, func(child metricsql.Expr) {
					me, ok := child.(*metricsql.MetricExpr)
					if !ok {
						return
					}
					for _, group := range me.LabelFilterss {
						for _, lf := range group {
							if lf.Label == "__name__" && !lf.IsNegative && !lf.IsRegexp {
								innerMetrics[lf.Value] = true
							}
						}
					}
				})
			}
			usage.groupBys = append(usage.groupBys, promGroupBy{
				labels:  slices.Clone(n.Modifier.Args),
				metrics: innerMetrics,
			})
		}
	})
	return usage
}

func emitPlatformMetricsSchema(t *testing.T, root string) map[string]map[string]bool {
	t.Helper()
	prevMP := otel.GetMeterProvider()
	prevWriter := logx.Reset()
	logx.SetWriter(logx.NewWriter(io.Discard))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		if err := mp.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
		logx.SetWriter(prevWriter)
	})

	emitWebMetrics(t)
	emitRPCMetrics(t)
	stopPool := emitPostgresMetrics(t)
	defer stopPool()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}

	schema := map[string]map[string]bool{}
	addLabels := func(name string, labels ...string) {
		if schema[name] == nil {
			schema[name] = map[string]bool{"job": true, "instance": true}
		}
		for _, l := range labels {
			schema[name][l] = true
		}
	}
	recordAttrSet := func(name string, set attribute.Set) {
		addLabels(name)
		for _, kv := range set.ToSlice() {
			schema[name][strings.ReplaceAll(string(kv.Key), ".", "_")] = true
		}
	}

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(m.Name, dp.Attributes)
				}
			case metricdata.Sum[float64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(m.Name, dp.Attributes)
				}
			case metricdata.Gauge[int64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(m.Name, dp.Attributes)
				}
			case metricdata.Gauge[float64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(m.Name, dp.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(m.Name+"_bucket", dp.Attributes)
					addLabels(m.Name+"_bucket", "le")
					recordAttrSet(m.Name+"_sum", dp.Attributes)
					recordAttrSet(m.Name+"_count", dp.Attributes)
				}
			default:
				t.Fatalf("unexpected OTel metric data type %T for %s", m.Data, m.Name)
			}
		}
	}

	for _, required := range []string{
		"http_server_requests_total",
		"http_server_duration_seconds_bucket",
		"access_decisions_total",
		"idempotency_outcomes_total",
		"http_degraded_responses_total",
		"rpc_server_calls_total",
		"rpc_server_duration_seconds_bucket",
		"rpc_client_calls_total",
		"rpc_client_duration_seconds_bucket",
		"db_operations_total",
		"db_operation_duration_seconds_bucket",
		"db_commit_outcomes_total",
		"db_pool_connections",
		"db_pool_acquire_canceled_total",
		"db_pool_empty_wait_seconds_total",
	} {
		if schema[required] == nil {
			t.Fatalf("live platform emission did not produce %s", required)
		}
	}

	jobsSchema := extractJobsMetricsSchema(t, filepath.Join(root, "internal", "platform", "jobs", "client.go"))
	for metricName, labels := range jobsSchema {
		for label := range labels {
			addLabels(metricName, label)
		}
	}

	return schema
}

func emitWebMetrics(t *testing.T) {
	t.Helper()
	degraded, err := web.ParseDegradedReason("cache_unavailable")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := web.New("contract", local.Config{
		Profile:       "local",
		ListenOn:      "127.0.0.1:8080",
		TimeoutMillis: 1000,
		MaxBytes:      256,
		MaxConcurrent: 4,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv.Routes.AddRoute(rest.Route{
		Method: http.MethodPost,
		Path:   "/items/:id",
		Handler: func(w http.ResponseWriter, _ *http.Request) {
			web.ObserveAccess(w, local.CallerUser, local.AccessSourceUnavailable)
			web.ObserveOperation(w, "0123456789abcdef", local.OutcomeUnknown)
			web.ObserveDegraded(w, degraded)
			web.OutcomeUnknown(w)
		},
	})
	router, err := rest.NewServerless(srv.Routes)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	router.Serve(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items/123", http.NoBody))
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("web emission returned %d, want 500", w.Code)
	}
}

func emitRPCMetrics(t *testing.T) {
	t.Helper()
	peerAddr := address(t)
	callerAddr := address(t)
	for callerAddr == peerAddr {
		callerAddr = address(t)
	}
	srv, err := peer.NewServer("contract-rpc", local.Config{
		Profile:       "local",
		ListenOn:      peerAddr,
		TimeoutMillis: 1000,
		MaxBytes:      4096,
		MaxConcurrent: 4,
	}, func(*grpc.Server) {}, peer.WithUnaryInterceptors(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		peer.ObserveAccess(ctx, local.CallerService, local.AccessSourceUnavailable)
		peer.ObserveOperation(ctx, "0123456789abcdef", local.OutcomeUnknown)
		return handle(ctx, req)
	}))
	if err != nil {
		t.Fatal(err)
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(t.Context())
	}()

	conn, err := rpcclient.ConnectLocal("contract",
		rpcclient.Caller{ListenOn: callerAddr, TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: peerAddr, TimeoutMillis: 1500},
	)
	if err != nil {
		srv.Stop()
		t.Fatal(err)
	}
	defer conn.Close()

	resp, checkErr := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
	srv.Stop()
	if err := <-serveErr; err != nil {
		t.Fatalf("peer server stopped with error: %v", err)
	}
	if checkErr != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("rpc health check failed: resp=%v err=%v", resp, checkErr)
	}
}

func emitPostgresMetrics(t *testing.T) func() {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/contract?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	stopPool := postgres.ObservePool(pool, "app")
	postgres.Observe(t.Context(), pool, postgres.Observation{
		Message: "contract postgres",
		Phase:   "commit",
		Elapsed: time.Millisecond,
		Outcome: "outcome_unknown",
		Cause:   "connection",
	})
	return stopPool
}

func extractJobsMetricsSchema(t *testing.T, filePath string) map[string]map[string]bool {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filePath, nil, 0)
	if err != nil {
		t.Fatal(err)
	}

	type instrumentMeta struct {
		name        string
		isHistogram bool
	}
	instruments := map[string]instrumentMeta{}
	schema := map[string]map[string]bool{}
	addLabel := func(name, label string) {
		if schema[name] == nil {
			schema[name] = map[string]bool{"job": true, "instance": true}
		}
		if label != "" {
			schema[name][label] = true
		}
	}

	ast.Inspect(file, func(n ast.Node) bool {
		assign, ok := n.(*ast.AssignStmt)
		if !ok || len(assign.Lhs) == 0 || len(assign.Rhs) != 1 {
			return true
		}
		call, ok := assign.Rhs[0].(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		var isHist bool
		switch sel.Sel.Name {
		case "Int64Counter", "Float64Counter", "Int64ObservableCounter", "Float64ObservableCounter", "Int64ObservableGauge":
			isHist = false
		case "Float64Histogram", "Int64Histogram":
			isHist = true
		default:
			return true
		}
		lit, ok := call.Args[0].(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		metricName, err := strconv.Unquote(lit.Value)
		if err != nil {
			t.Fatal(err)
		}
		lhsIdent, ok := assign.Lhs[0].(*ast.Ident)
		if !ok {
			return true
		}
		instruments[lhsIdent.Name] = instrumentMeta{name: metricName, isHistogram: isHist}
		if isHist {
			addLabel(metricName+"_bucket", "le")
			addLabel(metricName+"_sum", "")
			addLabel(metricName+"_count", "")
		} else {
			addLabel(metricName, "")
		}
		return true
	})

	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || (sel.Sel.Name != "Add" && sel.Sel.Name != "Record") {
			return true
		}
		recvSel, ok := sel.X.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		meta, found := instruments[recvSel.Sel.Name]
		if !found {
			return true
		}
		for _, arg := range call.Args {
			withAttrs, ok := arg.(*ast.CallExpr)
			if !ok {
				continue
			}
			fnSel, ok := withAttrs.Fun.(*ast.SelectorExpr)
			if !ok || fnSel.Sel.Name != "WithAttributes" {
				continue
			}
			for _, attrExpr := range withAttrs.Args {
				attrCall, ok := attrExpr.(*ast.CallExpr)
				if !ok || len(attrCall.Args) == 0 {
					continue
				}
				keyLit, ok := attrCall.Args[0].(*ast.BasicLit)
				if !ok || keyLit.Kind != token.STRING {
					continue
				}
				key, err := strconv.Unquote(keyLit.Value)
				if err != nil {
					t.Fatal(err)
				}
				promKey := strings.ReplaceAll(key, ".", "_")
				if meta.isHistogram {
					addLabel(meta.name+"_bucket", promKey)
					addLabel(meta.name+"_sum", promKey)
					addLabel(meta.name+"_count", promKey)
				} else {
					addLabel(meta.name, promKey)
				}
			}
		}
		return true
	})

	if schema["jobs_attempts_total"] == nil || schema["jobs_attempt_duration_seconds_bucket"] == nil {
		t.Fatalf("failed extracting jobs metrics from %s: got %v", filePath, schema)
	}
	return schema
}

func validatePromQLAgainstSchema(t *testing.T, origin, expr string, schema map[string]map[string]bool, alertRules map[string]bool) promExprUsage {
	t.Helper()
	usage := parsePromQLExpr(t, expr)
	if len(usage.metrics) == 0 {
		t.Errorf("%s references no metrics in %q", origin, expr)
		return usage
	}
	unionLabels := map[string]bool{}
	for metricName, labels := range usage.metrics {
		if metricName == "ALERTS" {
			for k := range labels {
				if k != "job" && k != "instance" && k != "alertname" && k != "alertstate" {
					t.Errorf("%s uses unknown ALERTS label %q", origin, k)
				}
			}
			for _, k := range []string{"job", "instance", "alertname", "alertstate"} {
				unionLabels[k] = true
			}
			for alertName := range usage.alertNames {
				if !alertRules[alertName] {
					t.Errorf("%s references unknown alertname %q", origin, alertName)
				}
			}
			continue
		}
		allowed, ok := schema[metricName]
		if !ok {
			t.Errorf("%s references unemitted metric %q", origin, metricName)
			continue
		}
		for k := range allowed {
			unionLabels[k] = true
		}
		for label := range labels {
			if !allowed[label] {
				t.Errorf("%s references unknown label %q on metric %q (emitted labels: %v)", origin, label, metricName, allowed)
			}
		}
	}
	for _, gb := range usage.groupBys {
		for _, label := range gb.labels {
			for metricName := range gb.metrics {
				if metricName == "ALERTS" {
					continue
				}
				allowed, ok := schema[metricName]
				if ok && !allowed[label] {
					t.Errorf("%s groups %s by unknown label %q (emitted labels: %v)", origin, metricName, label, allowed)
				}
			}
		}
	}
	for label := range usage.groupByLabels {
		if !unionLabels[label] {
			t.Errorf("%s groups by unknown label %q (available: %v)", origin, label, unionLabels)
		}
	}
	return usage
}

func TestOperationsArtifactsContract(t *testing.T) {
	root := filepath.Join("..", "..")
	schema := emitPlatformMetricsSchema(t, root)
	rulesDoc := readPrometheusRules(t, root)
	if len(rulesDoc.Groups) != 1 || len(rulesDoc.Groups[0].Rules) == 0 {
		t.Fatalf("missing application diagnostics rules: %+v", rulesDoc.Groups)
	}
	alertRules := map[string]bool{}
	alertRuleLabels := map[string]map[string]bool{}
	for _, r := range rulesDoc.Groups[0].Rules {
		alertRules[r.Alert] = true
		alertRuleLabels[r.Alert] = parsePromQLExpr(t, r.Expr).groupByLabels
	}

	t.Run("prometheus_rules", func(t *testing.T) {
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
		anchorCache := map[string]map[string]bool{}
		for _, r := range rulesDoc.Groups[0].Rules {
			if !firing[r.Alert] {
				t.Errorf("missing promtool firing case for %s", r.Alert)
			}
			delete(firing, r.Alert)
			if r.Alert == "" || r.Expr == "" || r.Annotations["summary"] == "" || r.Annotations["description"] == "" {
				t.Errorf("rule %q missing required metadata", r.Alert)
			}
			runbookPath, fragment, hasFragment := strings.Cut(r.Annotations["runbook_section"], "#")
			if runbookPath == "" || !hasFragment || fragment == "" {
				t.Errorf("rule %q must specify runbook_section with file#fragment, got %q", r.Alert, r.Annotations["runbook_section"])
			} else {
				fullPath := filepath.Join(root, runbookPath)
				if _, err := os.Stat(fullPath); err != nil {
					if errors.Is(err, os.ErrNotExist) {
						t.Errorf("rule %q references missing runbook %q", r.Alert, runbookPath)
					} else {
						t.Errorf("rule %q runbook %q stat error: %v", r.Alert, runbookPath, err)
					}
				} else {
					anchors := anchorCache[fullPath]
					if anchors == nil {
						anchors = parseMarkdownAnchors(t, fullPath)
						anchorCache[fullPath] = anchors
					}
					if !anchors[fragment] {
						t.Errorf("rule %q references missing runbook anchor #%s in %s", r.Alert, fragment, runbookPath)
					}
				}
			}
			if r.Labels["tuning_required"] == "product" && r.For == "" {
				t.Errorf("product-tunable rule %q must declare a starting for duration", r.Alert)
			}
			checkPrivateLabels(t, r.Alert, r.Expr)
			usage := validatePromQLAgainstSchema(t, "rule "+r.Alert, r.Expr, schema, alertRules)
			for _, annKey := range []string{"summary", "description"} {
				for _, match := range labelTplPattern.FindAllStringSubmatch(r.Annotations[annKey], -1) {
					lbl := match[1]
					if len(usage.groupByLabels) > 0 && !usage.groupByLabels[lbl] {
						t.Errorf("rule %q annotation %s references $labels.%s not preserved by grouping labels %v", r.Alert, annKey, lbl, usage.groupByLabels)
					}
				}
			}
		}
		for name := range firing {
			t.Errorf("missing rule for promtool case %s", name)
		}
	})

	t.Run("grafana_dashboard", func(t *testing.T) {
		dash := readDashboard(t, root)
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
				usage := parsePromQLExpr(t, v.Definition)
				if len(usage.nameRegexes) == 0 {
					t.Errorf("job variable definition missing __name__ matcher: %q", v.Definition)
				}
				for _, pattern := range usage.nameRegexes {
					for metricName := range strings.SplitSeq(pattern, "|") {
						if schema[metricName] == nil {
							t.Errorf("job variable references unemitted metric %q", metricName)
						}
					}
				}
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
				usage := validatePromQLAgainstSchema(t, p.Title+"/"+tgt.RefID, tgt.Expr, schema, alertRules)
				allowedLegend := map[string]bool{}
				if len(usage.groupByLabels) > 0 {
					for lbl := range usage.groupByLabels {
						allowedLegend[lbl] = true
					}
				} else {
					for metricName := range usage.metrics {
						if metricName == "ALERTS" {
							for _, lbl := range []string{"job", "instance", "alertname", "alertstate"} {
								allowedLegend[lbl] = true
							}
							for alertName := range usage.alertNames {
								for lbl := range alertRuleLabels[alertName] {
									allowedLegend[lbl] = true
								}
							}
							continue
						}
						for lbl := range schema[metricName] {
							allowedLegend[lbl] = true
						}
					}
				}
				for _, match := range legendVarPattern.FindAllStringSubmatch(tgt.LegendFormat, -1) {
					lbl := match[1]
					if !allowedLegend[lbl] {
						t.Errorf("panel %d/%s legendFormat references unknown label {{%s}} (allowed: %v)", p.ID, tgt.RefID, lbl, allowedLegend)
					}
				}
			}
		}
		if len(panelIDs) == 0 {
			t.Fatal("dashboard has no query panels")
		}
	})
}
