package contract_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/VictoriaMetrics/metricsql"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/yuin/goldmark"
	mdast "github.com/yuin/goldmark/ast"
	mdtext "github.com/yuin/goldmark/text"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/jobs/jobstest"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/telemetry"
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
	raw, err := os.ReadFile(filepath.Join(root, "deploy", "observability", "grafana-application-diagnostics.json"))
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
	raw, err := os.ReadFile(filepath.Join(root, "deploy", "observability", "prometheus-rules.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc prometheusRulesDoc
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected trailing YAML document: %v", err)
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
	op      string
	labels  []string
	metrics map[string]bool
}

type promExprUsage struct {
	parsed           metricsql.Expr
	metrics          map[string]map[string]bool
	groupByLabels    map[string]bool
	groupBys         []promGroupBy
	alertNames       map[string]bool
	nameRegexes      []string
	missingJobFilter []string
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
		parsed:        parsed,
		metrics:       map[string]map[string]bool{},
		groupByLabels: map[string]bool{},
		alertNames:    map[string]bool{},
	}
	metricsql.VisitAll(parsed, func(e metricsql.Expr) {
		switch n := e.(type) {
		case *metricsql.MetricExpr:
			for _, group := range n.LabelFilterss {
				var metricName string
				hasJobFilter := false
				for _, lf := range group {
					if lf.Label == "job" && lf.IsRegexp && !lf.IsNegative && lf.Value == "$job" {
						hasJobFilter = true
					}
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
				if !hasJobFilter {
					selector := metricName
					if selector == "" {
						selector = string(n.AppendString(nil))
					}
					usage.missingJobFilter = append(usage.missingJobFilter, selector)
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
			op := strings.ToLower(n.Modifier.Op)
			if op != "by" && op != "without" {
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
				op:      op,
				labels:  slices.Clone(n.Modifier.Args),
				metrics: innerMetrics,
			})
		}
	})
	return usage
}

func emitPlatformMetricsSchema(t *testing.T) map[string]map[string]bool {
	t.Helper()
	discardLogs(t)
	prevLimit := debug.SetMemoryLimit(512 << 20)
	t.Cleanup(func() { debug.SetMemoryLimit(prevLimit) })

	reader := oteltest.RecordMetrics(t, sdkmetric.WithProducer(telemetry.NewSchedulerLatencyProducer()))
	stopRuntime, err := telemetry.ObserveRuntime(otel.GetMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	defer stopRuntime()

	emitWebMetrics(t)
	emitRPCMetrics(t)
	idempotency.RecordOutcome(t.Context(), "invitations.create", idempotency.OutcomeCreated)
	jobstest.EmitAttemptMetrics(t.Context())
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

	promName := func(m metricdata.Metrics) string {
		name := strings.ReplaceAll(m.Name, ".", "_")
		switch m.Unit {
		case "s":
			if !strings.HasSuffix(name, "_seconds") {
				name += "_seconds"
			}
		case "By":
			if !strings.HasSuffix(name, "_bytes") {
				name += "_bytes"
			}
		case "%":
			if !strings.HasSuffix(name, "_percent") {
				name += "_percent"
			}
		}
		switch data := m.Data.(type) {
		case metricdata.Sum[int64]:
			if data.IsMonotonic && !strings.HasSuffix(name, "_total") {
				name += "_total"
			}
		case metricdata.Sum[float64]:
			if data.IsMonotonic && !strings.HasSuffix(name, "_total") {
				name += "_total"
			}
		}
		return name
	}

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			base := promName(m)
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(base, dp.Attributes)
				}
			case metricdata.Sum[float64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(base, dp.Attributes)
				}
			case metricdata.Gauge[int64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(base, dp.Attributes)
				}
			case metricdata.Gauge[float64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(base, dp.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					recordAttrSet(base+"_bucket", dp.Attributes)
					addLabels(base+"_bucket", "le")
					recordAttrSet(base+"_sum", dp.Attributes)
					recordAttrSet(base+"_count", dp.Attributes)
				}
			default:
				t.Fatalf("unexpected OTel metric data type %T for %s", m.Data, m.Name)
			}
		}
	}

	for _, required := range []string{
		"http_server_request_duration_seconds_count",
		"http_server_request_duration_seconds_bucket",
		"auth_source_errors_total",
		"idempotency_outcomes_total",
		"rpc_server_call_duration_seconds_count",
		"rpc_server_call_duration_seconds_bucket",
		"rpc_client_call_duration_seconds_count",
		"rpc_client_call_duration_seconds_bucket",
		"db_operations_total",
		"db_operation_duration_seconds_bucket",
		"db_commit_outcomes_total",
		"db_pool_connections",
		"db_pool_acquire_canceled_total",
		"db_pool_empty_wait_seconds_total",
		"jobs_attempts_total",
		"jobs_attempt_duration_seconds_bucket",
		"go_memory_used_bytes",
		"go_memory_limit_bytes",
		"go_memory_gc_goal_bytes",
		"go_memory_allocated_bytes_total",
		"go_memory_gc_cycles_total",
		"go_memory_heap_live_bytes",
		"go_gc_limiter_last_enabled_cycle",
		"go_cpu_time_seconds_total",
		"go_goroutine_count",
		"go_goroutines_runnable",
		"go_processor_limit",
		"go_threads",
		"go_config_gogc_percent",
		"go_schedule_duration_seconds_bucket",
	} {
		if schema[required] == nil {
			t.Fatalf("live platform emission did not produce %s", required)
		}
	}

	for metricName, labels := range schema {
		for _, forbidden := range []string{"server_address", "server_port", "network_peer_address", "network_peer_port", "client_address", "client_port"} {
			if labels[forbidden] {
				t.Fatalf("live metric %s leaked high-cardinality label %s", metricName, forbidden)
			}
		}
	}

	return schema
}

func emitWebMetrics(t *testing.T) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		identity.RecordAuthSourceError(r.Context(), identity.AuthSourceUnavailable)
		web.OutcomeUnknown(w)
	})
	srv, err := web.New(local.Server{
		ListenOn:           "127.0.0.1:8080",
		TimeoutMillis:      1000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           256,
		MaxConcurrent:      4,
	}, mux)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items/123", http.NoBody))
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
	srv, err := peer.NewServer(local.Config{
		Profile:       "local",
		ListenOn:      peerAddr,
		TimeoutMillis: 1000,
		MaxBytes:      4096,
		MaxConcurrent: 4,
	}, func(*grpc.Server) {}, peer.WithUnaryInterceptors(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "fail" {
			identity.RecordAuthSourceError(ctx, identity.AuthSourceTimeout)
			return nil, status.Error(codes.Unavailable, "unavailable")
		}
		return handle(ctx, req)
	}))
	if err != nil {
		t.Fatal(err)
	}
	checkCtx, cancelCheck := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelCheck()
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(t.Context())
		cancelCheck()
	}()
	stopServer := sync.OnceFunc(func() {
		srv.Stop()
		if err := <-serveErr; err != nil {
			t.Errorf("peer server stopped with error: %v", err)
		}
	})
	defer stopServer()

	conn, err := rpcclient.ConnectLocal("contract",
		rpcclient.Caller{ListenOn: callerAddr, TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: peerAddr, TimeoutMillis: 1500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := healthpb.NewHealthClient(conn)
	resp, checkErr := client.Check(checkCtx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
	_, failErr := client.Check(checkCtx, &healthpb.HealthCheckRequest{Service: "fail"})
	stopServer()
	if checkErr != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("rpc health check failed: resp=%v err=%v", resp, checkErr)
	}
	if status.Code(failErr) != codes.Unavailable {
		t.Fatalf("rpc failing health check = %v, want Unavailable", failErr)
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
	_ = (postgres.Observer{Pool: pool, Message: "contract postgres"}).Observe(
		t.Context(), "commit", time.Now().Add(-time.Millisecond),
		errors.Join(postgres.ErrCommitUnknown, io.ErrUnexpectedEOF),
	)
	return stopPool
}

func validatePromQLAgainstSchema(t *testing.T, origin, expr string, schema map[string]map[string]bool, alertRules map[string]bool) (promExprUsage, map[string]bool) {
	t.Helper()
	usage := parsePromQLExpr(t, expr)
	unionLabels := map[string]bool{}
	if len(usage.metrics) == 0 {
		t.Errorf("%s references no metrics in %q", origin, expr)
		return usage, unionLabels
	}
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
		maps.Copy(unionLabels, allowed)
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
	return usage, unionLabels
}

func isScalarExpr(e metricsql.Expr) bool {
	switch n := e.(type) {
	case *metricsql.NumberExpr, *metricsql.StringExpr, *metricsql.DurationExpr:
		return true
	case *metricsql.FuncExpr:
		return strings.EqualFold(n.Name, "scalar")
	default:
		return false
	}
}

func intersectLabelSets(a, b map[string]bool) map[string]bool {
	out := map[string]bool{}
	for k := range a {
		if b[k] {
			out[k] = true
		}
	}
	return out
}

func metricGroupLabels(group []metricsql.LabelFilter, schema, alertRuleLabels map[string]map[string]bool) map[string]bool {
	var metricName, alertName string
	for _, lf := range group {
		if lf.Label == "__name__" && !lf.IsNegative && !lf.IsRegexp {
			metricName = lf.Value
		}
		if lf.Label == "alertname" && !lf.IsNegative && !lf.IsRegexp {
			alertName = lf.Value
		}
	}
	out := map[string]bool{}
	if metricName == "ALERTS" {
		for _, k := range []string{"job", "instance", "alertname", "alertstate"} {
			out[k] = true
		}
		if alertName != "" {
			maps.Copy(out, alertRuleLabels[alertName])
		}
		return out
	}
	maps.Copy(out, schema[metricName])
	return out
}

func promOutputLabels(e metricsql.Expr, schema, alertRuleLabels map[string]map[string]bool) map[string]bool {
	switch n := e.(type) {
	case *metricsql.MetricExpr:
		var common map[string]bool
		for _, group := range n.LabelFilterss {
			lbls := metricGroupLabels(group, schema, alertRuleLabels)
			if common == nil {
				common = lbls
			} else {
				common = intersectLabelSets(common, lbls)
			}
		}
		if common == nil {
			return map[string]bool{}
		}
		return common
	case *metricsql.RollupExpr:
		return promOutputLabels(n.Expr, schema, alertRuleLabels)
	case *metricsql.AggrFuncExpr:
		var inner map[string]bool
		for _, arg := range n.Args {
			if isScalarExpr(arg) {
				continue
			}
			lbls := promOutputLabels(arg, schema, alertRuleLabels)
			if inner == nil {
				inner = lbls
			} else {
				inner = intersectLabelSets(inner, lbls)
			}
		}
		if inner == nil {
			inner = map[string]bool{}
		}
		switch strings.ToLower(n.Name) {
		case "topk", "bottomk", "limitk", "limit_ratio":
			return inner
		}
		switch strings.ToLower(n.Modifier.Op) {
		case "by":
			out := map[string]bool{}
			for _, lbl := range n.Modifier.Args {
				if inner[lbl] {
					out[lbl] = true
				}
			}
			return out
		case "without":
			out := maps.Clone(inner)
			for _, lbl := range n.Modifier.Args {
				delete(out, lbl)
			}
			return out
		default:
			return map[string]bool{}
		}
	case *metricsql.FuncExpr:
		switch strings.ToLower(n.Name) {
		case "vector", "scalar", "time", "pi":
			return map[string]bool{}
		}
		var out map[string]bool
		for _, arg := range n.Args {
			if isScalarExpr(arg) {
				continue
			}
			out = promOutputLabels(arg, schema, alertRuleLabels)
			break
		}
		if out == nil {
			return map[string]bool{}
		}
		if strings.EqualFold(n.Name, "histogram_quantile") {
			delete(out, "le")
		}
		if strings.EqualFold(n.Name, "label_replace") && len(n.Args) >= 2 {
			if dst, ok := n.Args[1].(*metricsql.StringExpr); ok && dst.S != "" {
				out[dst.S] = true
			}
		}
		return out
	case *metricsql.BinaryOpExpr:
		leftScalar, rightScalar := isScalarExpr(n.Left), isScalarExpr(n.Right)
		switch {
		case leftScalar && rightScalar:
			return map[string]bool{}
		case leftScalar:
			return promOutputLabels(n.Right, schema, alertRuleLabels)
		case rightScalar:
			return promOutputLabels(n.Left, schema, alertRuleLabels)
		}
		left := promOutputLabels(n.Left, schema, alertRuleLabels)
		right := promOutputLabels(n.Right, schema, alertRuleLabels)
		switch strings.ToLower(n.Op) {
		case "or":
			return intersectLabelSets(left, right)
		case "and", "unless":
			return left
		}
		switch strings.ToLower(n.JoinModifier.Op) {
		case "group_left":
			out := maps.Clone(left)
			for _, lbl := range n.JoinModifier.Args {
				if right[lbl] {
					out[lbl] = true
				}
			}
			return out
		case "group_right":
			out := maps.Clone(right)
			for _, lbl := range n.JoinModifier.Args {
				if left[lbl] {
					out[lbl] = true
				}
			}
			return out
		default:
			return intersectLabelSets(left, right)
		}
	default:
		return map[string]bool{}
	}
}

func TestPromQLOutputLabelsFalsification(t *testing.T) {
	schema := map[string]map[string]bool{
		"m_a": {"job": true, "route": true, "le": true},
		"m_b": {"job": true, "code": true},
	}
	alerts := map[string]map[string]bool{
		"AlertA": {"job": true, "route": true},
	}
	for _, tc := range []struct {
		name string
		expr string
		want map[string]bool
	}{
		{
			name: "ungrouped_sum_strips_all_labels",
			expr: `sum(increase(m_a[5m])) > 0`,
			want: map[string]bool{},
		},
		{
			name: "without_drops_listed_labels",
			expr: `sum without (job) (rate(m_a[5m]))`,
			want: map[string]bool{"route": true, "le": true},
		},
		{
			name: "or_intersects_mixed_grouped_and_ungrouped_branches",
			expr: `sum by (job, route) (rate(m_a[5m])) or sum(rate(m_b[5m]))`,
			want: map[string]bool{},
		},
		{
			name: "or_intersects_mismatched_by_branches",
			expr: `sum by (job, route) (rate(m_a[5m])) or sum by (job) (rate(m_b[5m]))`,
			want: map[string]bool{"job": true},
		},
		{
			name: "outer_ungrouped_strips_inner_by",
			expr: `sum(sum by (job) (rate(m_a[5m])))`,
			want: map[string]bool{},
		},
		{
			name: "outer_by_cannot_resurrect_dropped_label",
			expr: `sum by (job, route) (sum by (job) (rate(m_a[5m])))`,
			want: map[string]bool{"job": true},
		},
		{
			name: "histogram_quantile_drops_le",
			expr: `histogram_quantile(0.95, sum by (job, le) (rate(m_a[5m])))`,
			want: map[string]bool{"job": true},
		},
		{
			name: "alerts_metric_includes_rule_labels",
			expr: `ALERTS{alertname="AlertA",job=~"$job"}`,
			want: map[string]bool{"job": true, "instance": true, "alertname": true, "alertstate": true, "route": true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usage := parsePromQLExpr(t, tc.expr)
			got := promOutputLabels(usage.parsed, schema, alerts)
			if !maps.Equal(got, tc.want) {
				t.Fatalf("promOutputLabels(%s) = %v, want %v", tc.expr, got, tc.want)
			}
		})
	}
}

func TestOperationsArtifactsContract(t *testing.T) {
	root := filepath.Join("..", "..")
	schema := emitPlatformMetricsSchema(t)
	rulesDoc := readPrometheusRules(t, root)
	if len(rulesDoc.Groups) != 1 || len(rulesDoc.Groups[0].Rules) == 0 {
		t.Fatalf("missing application diagnostics rules: %+v", rulesDoc.Groups)
	}
	alertRules := map[string]bool{}
	alertRuleLabels := map[string]map[string]bool{}
	for _, r := range rulesDoc.Groups[0].Rules {
		alertRules[r.Alert] = true
		usage := parsePromQLExpr(t, r.Expr)
		alertRuleLabels[r.Alert] = promOutputLabels(usage.parsed, schema, nil)
	}

	t.Run("prometheus_rules", func(t *testing.T) {
		tests, err := os.ReadFile(filepath.Join(root, "deploy", "observability", "prometheus-rules-test.yaml"))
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
			usage, _ := validatePromQLAgainstSchema(t, "rule "+r.Alert, r.Expr, schema, alertRules)
			preserved := promOutputLabels(usage.parsed, schema, nil)
			for _, annKey := range []string{"summary", "description"} {
				for _, match := range labelTplPattern.FindAllStringSubmatch(r.Annotations[annKey], -1) {
					lbl := match[1]
					if !preserved[lbl] {
						t.Errorf("rule %q annotation %s references $labels.%s not guaranteed by expression output labels %v", r.Alert, annKey, lbl, preserved)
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
				checkPrivateLabels(t, p.Title+"/"+tgt.RefID, tgt.Expr)
				usage, _ := validatePromQLAgainstSchema(t, p.Title+"/"+tgt.RefID, tgt.Expr, schema, alertRules)
				if len(usage.missingJobFilter) > 0 {
					t.Errorf("panel %d/%s missing job=~\"$job\" filter on selectors %v in: %s", p.ID, tgt.RefID, usage.missingJobFilter, tgt.Expr)
				}
				allowedLegend := promOutputLabels(usage.parsed, schema, alertRuleLabels)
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
