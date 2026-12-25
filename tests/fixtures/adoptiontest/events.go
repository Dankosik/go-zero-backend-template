package adoptiontest

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

type RequiredTest struct {
	Package string
	Test    string
}

type GoTestResult struct {
	Packages      []string
	EmptyPackages []string
	Tests         []RequiredTest
}

type testEvent struct {
	Action      string `json:"Action"`
	Package     string `json:"Package"`
	Test        string `json:"Test"`
	Output      string `json:"Output"`
	OutputType  string `json:"OutputType"`
	ImportPath  string `json:"ImportPath"`
	FailedBuild string `json:"FailedBuild"`
}

// EventVerifier consumes a go test -json event stream and enforces that every
// executed test and package finishes cleanly with zero skips or leaks.
type EventVerifier struct {
	liveOut       io.Writer
	activePkgs    map[string]int
	activeTests   map[RequiredTest]int
	emptyPkgs     map[string]bool
	passedPkgs    map[string]bool
	passedTests   map[RequiredTest]int
	pkgOutputs    map[string]*strings.Builder
	testOutputs   map[RequiredTest]*strings.Builder
	failedPkgs    []string
	failedTests   []RequiredTest
	skippedPkgs   []string
	skippedTests  []RequiredTest
	buildFailures []string
	buildOutput   strings.Builder
	eventCount    int
	parseErr      error
}

// NewEventVerifier returns a verifier for a go test -json stream. When liveOut
// is non-nil, non-frame test and build output lines are forwarded as they arrive.
func NewEventVerifier(liveOut io.Writer) *EventVerifier {
	return &EventVerifier{
		liveOut:     liveOut,
		activePkgs:  map[string]int{},
		activeTests: map[RequiredTest]int{},
		emptyPkgs:   map[string]bool{},
		passedPkgs:  map[string]bool{},
		passedTests: map[RequiredTest]int{},
		pkgOutputs:  map[string]*strings.Builder{},
		testOutputs: map[RequiredTest]*strings.Builder{},
	}
}

func RunGoTest(t *testing.T, dir string, args []string, required ...RequiredTest) {
	t.Helper()
	_ = RunGoTestResult(t, dir, args, required...)
}

func RunGoTestResult(t *testing.T, dir string, args []string, required ...RequiredTest) GoTestResult {
	t.Helper()
	cmdArgs := append([]string{"test", "-json"}, args...)
	cmd := exec.CommandContext(t.Context(), "go", cmdArgs...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GOWORK=off",
		"GOPROXY=off",
		"GOENV=off",
		"GOFLAGS=",
		"GOTOOLCHAIN=local",
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	result, verifyErr := VerifyGoTestResult(stdout.Bytes(), stderr.Bytes(), err, required...)
	if verifyErr != nil {
		t.Fatalf("go %v failed: %v", cmdArgs, verifyErr)
	}
	return result
}

func VerifyGoTestResult(stdout, stderr []byte, runErr error, required ...RequiredTest) (GoTestResult, error) {
	v := NewEventVerifier(nil)
	v.Read(bytes.NewReader(stdout))
	return v.Verify(stderr, runErr, required...)
}

// Read consumes newline-delimited JSON events from r until EOF. After a parse
// error, remaining bytes are drained so subprocess pipes never block.
func (v *EventVerifier) Read(r io.Reader) {
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 && v.parseErr == nil {
			v.consumeLine(line)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && v.parseErr == nil {
				v.parseErr = fmt.Errorf("read go test JSON stream: %w", err)
			}
			return
		}
	}
}

func (v *EventVerifier) consumeLine(line []byte) {
	if !bytes.HasSuffix(line, []byte{'\n'}) {
		v.parseErr = fmt.Errorf("truncated go test JSON output: %q", string(line))
		return
	}
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		v.parseErr = errors.New("unexpected empty line in go test JSON output")
		return
	}
	var ev testEvent
	if err := json.Unmarshal(trimmed, &ev); err != nil {
		v.parseErr = fmt.Errorf("malformed go test JSON event %q: %w", string(trimmed), err)
		return
	}
	if ev.Action == "" {
		v.parseErr = fmt.Errorf("go test JSON event missing Action: %q", string(trimmed))
		return
	}
	v.eventCount++

	switch ev.Action {
	case "build-output":
		v.buildOutput.WriteString(ev.Output)
		v.writeLive(ev.Output, ev.OutputType)
	case "build-fail":
		v.buildFailures = append(v.buildFailures, cmp.Or(ev.ImportPath, ev.Package, "<unknown>"))
	case "start":
		if ev.Package == "" {
			v.parseErr = fmt.Errorf("start event missing Package: %q", string(trimmed))
			return
		}
		v.activePkgs[ev.Package]++
	case "run":
		if ev.Package == "" || ev.Test == "" {
			v.parseErr = fmt.Errorf("run event missing Package or Test: %q", string(trimmed))
			return
		}
		if v.activePkgs[ev.Package] == 0 {
			v.parseErr = fmt.Errorf("run without package start for %s.%s", ev.Package, ev.Test)
			return
		}
		v.activeTests[RequiredTest{Package: ev.Package, Test: ev.Test}]++
	case "output":
		if ev.Test == "" && ev.Package != "" {
			if strings.HasSuffix(ev.Output, "\t"+ev.Package+"\t[no test files]\n") {
				v.emptyPkgs[ev.Package] = true
				return
			}
			out := v.pkgOutputs[ev.Package]
			if out == nil {
				out = &strings.Builder{}
				v.pkgOutputs[ev.Package] = out
			}
			out.WriteString(ev.Output)
		} else if ev.Test != "" && ev.Package != "" {
			key := RequiredTest{Package: ev.Package, Test: ev.Test}
			out := v.testOutputs[key]
			if out == nil {
				out = &strings.Builder{}
				v.testOutputs[key] = out
			}
			out.WriteString(ev.Output)
		}
		v.writeLive(ev.Output, ev.OutputType)
	case "pass":
		if ev.Test != "" {
			key := RequiredTest{Package: ev.Package, Test: ev.Test}
			if v.activeTests[key] == 0 {
				v.parseErr = fmt.Errorf("pass without run for %s.%s", ev.Package, ev.Test)
				return
			}
			decrement(v.activeTests, key)
			v.passedTests[key]++
			return
		}
		if ev.Package == "" {
			v.parseErr = fmt.Errorf("package pass missing Package: %q", string(trimmed))
			return
		}
		if v.activePkgs[ev.Package] == 0 {
			v.parseErr = fmt.Errorf("package pass without start for %s", ev.Package)
			return
		}
		decrement(v.activePkgs, ev.Package)
		v.passedPkgs[ev.Package] = true
	case "fail":
		if ev.Test != "" {
			key := RequiredTest{Package: ev.Package, Test: ev.Test}
			decrement(v.activeTests, key)
			v.failedTests = append(v.failedTests, key)
			return
		}
		decrement(v.activePkgs, ev.Package)
		v.failedPkgs = append(v.failedPkgs, ev.Package)
		if ev.FailedBuild != "" {
			v.buildFailures = append(v.buildFailures, ev.FailedBuild)
		}
	case "skip":
		if ev.Test != "" {
			key := RequiredTest{Package: ev.Package, Test: ev.Test}
			decrement(v.activeTests, key)
			v.skippedTests = append(v.skippedTests, key)
			return
		}
		decrement(v.activePkgs, ev.Package)
		if !v.emptyPkgs[ev.Package] {
			v.skippedPkgs = append(v.skippedPkgs, ev.Package)
		}
	case "pause", "cont", "bench", "attr", "artifacts":
	default:
		v.parseErr = fmt.Errorf("unknown go test JSON action %q", ev.Action)
	}
}

func (v *EventVerifier) writeLive(output, outputType string) {
	if v.liveOut != nil && outputType != "frame" {
		_, _ = io.WriteString(v.liveOut, output)
	}
}

// Verify evaluates the consumed stream against process exit status, stderr, and
// required tests, returning sorted passing results or an aggregated error.
func (v *EventVerifier) Verify(stderr []byte, runErr error, required ...RequiredTest) (GoTestResult, error) {
	var problems []string
	if runErr != nil {
		problems = append(problems, fmt.Sprintf("process exited with error: %v", runErr))
	}
	if v.parseErr != nil {
		problems = append(problems, v.parseErr.Error())
	}
	if v.eventCount == 0 {
		problems = append(problems, "no go test JSON events produced")
	}
	if len(v.buildFailures) > 0 {
		problems = append(problems, fmt.Sprintf("build failures: %v", v.buildFailures))
	}
	if len(v.failedPkgs) > 0 {
		problems = append(problems, fmt.Sprintf("failed packages: %v", v.failedPkgs))
	}
	if len(v.failedTests) > 0 {
		problems = append(problems, fmt.Sprintf("failed tests: %v", v.failedTests))
	}
	if len(v.skippedTests) > 0 {
		problems = append(problems, fmt.Sprintf("skipped tests: %v", v.skippedTests))
	}
	if len(v.skippedPkgs) > 0 {
		problems = append(problems, fmt.Sprintf("skipped packages: %v", v.skippedPkgs))
	}
	if len(v.activePkgs) > 0 {
		problems = append(problems, fmt.Sprintf("unfinished packages: %v", slices.Sorted(maps.Keys(v.activePkgs))))
	}
	if len(v.activeTests) > 0 {
		keys := make([]string, 0, len(v.activeTests))
		for test := range v.activeTests {
			keys = append(keys, test.Package+"."+test.Test)
		}
		slices.Sort(keys)
		problems = append(problems, fmt.Sprintf("unfinished tests: %v", keys))
	}
	if len(v.passedTests) == 0 && v.parseErr == nil && runErr == nil {
		problems = append(problems, "no tests passed")
	}
	for _, req := range required {
		if req.Package == "" || req.Test == "" {
			problems = append(problems, fmt.Sprintf("invalid required test %+v", req))
			continue
		}
		if count := v.passedTests[req]; count != 1 {
			problems = append(problems, fmt.Sprintf("required test %s.%s passed %d times, want 1", req.Package, req.Test, count))
			continue
		}
		if !v.passedPkgs[req.Package] {
			problems = append(problems, fmt.Sprintf("required package %s did not finish with pass", req.Package))
		}
	}
	if len(problems) == 0 {
		tests := slices.Collect(maps.Keys(v.passedTests))
		slices.SortFunc(tests, func(a, b RequiredTest) int {
			return cmp.Or(cmp.Compare(a.Package, b.Package), cmp.Compare(a.Test, b.Test))
		})
		executedPkgs := make(map[string]struct{}, len(v.passedPkgs))
		for _, test := range tests {
			if v.passedPkgs[test.Package] {
				executedPkgs[test.Package] = struct{}{}
			}
		}
		return GoTestResult{
			Packages:      slices.Sorted(maps.Keys(executedPkgs)),
			EmptyPackages: slices.Sorted(maps.Keys(v.emptyPkgs)),
			Tests:         tests,
		}, nil
	}

	var b strings.Builder
	b.WriteString(strings.Join(problems, "; "))
	if buildText := strings.TrimSpace(v.buildOutput.String()); buildText != "" {
		b.WriteString("\nbuild output:\n")
		b.WriteString(buildText)
	}
	for _, fp := range v.failedPkgs {
		if out := v.pkgOutputs[fp]; out != nil {
			if text := strings.TrimSpace(out.String()); text != "" {
				b.WriteString("\nfailed package output (")
				b.WriteString(fp)
				b.WriteString("):\n")
				b.WriteString(text)
			}
		}
	}
	for _, ft := range v.failedTests {
		if out := v.testOutputs[ft]; out != nil {
			if text := strings.TrimSpace(out.String()); text != "" {
				b.WriteString("\nfailed test output (")
				b.WriteString(ft.Package)
				b.WriteByte('.')
				b.WriteString(ft.Test)
				b.WriteString("):\n")
				b.WriteString(text)
			}
		}
	}
	if errText := strings.TrimSpace(string(stderr)); errText != "" {
		b.WriteString("\nstderr:\n")
		b.WriteString(errText)
	}
	return GoTestResult{}, errors.New(b.String())
}

func decrement[K comparable](counts map[K]int, key K) {
	if n := counts[key]; n <= 1 {
		delete(counts, key)
		return
	}
	counts[key]--
}
