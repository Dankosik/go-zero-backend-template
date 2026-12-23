package adoptiontest

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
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
	Packages []string
	Tests    []RequiredTest
}

type testEvent struct {
	Action      string `json:"Action"`
	Package     string `json:"Package"`
	Test        string `json:"Test"`
	Output      string `json:"Output"`
	ImportPath  string `json:"ImportPath"`
	FailedBuild string `json:"FailedBuild"`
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

func VerifyGoTest(stdout, stderr []byte, runErr error, required ...RequiredTest) error {
	_, err := VerifyGoTestResult(stdout, stderr, runErr, required...)
	return err
}

func VerifyGoTestResult(stdout, stderr []byte, runErr error, required ...RequiredTest) (GoTestResult, error) {
	var (
		activePkgs    = map[string]int{}
		activeTests   = map[RequiredTest]int{}
		emptyPkgs     = map[string]bool{}
		passedPkgs    = map[string]bool{}
		passedTests   = map[RequiredTest]int{}
		pkgOutputs    = map[string]*strings.Builder{}
		testOutputs   = map[RequiredTest]*strings.Builder{}
		failedPkgs    []string
		failedTests   []RequiredTest
		skippedPkgs   []string
		skippedTests  []RequiredTest
		buildFailures []string
		buildOutput   strings.Builder
		eventCount    int
		parseErr      error
	)

	reader := bufio.NewReader(bytes.NewReader(stdout))
	for {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				parseErr = fmt.Errorf("truncated go test JSON output: %q", string(line))
			}
			break
		}
		if err != nil {
			parseErr = fmt.Errorf("read go test JSON output: %w", err)
			break
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			parseErr = errors.New("unexpected empty line in go test JSON output")
			break
		}
		var ev testEvent
		if err := json.Unmarshal(trimmed, &ev); err != nil {
			parseErr = fmt.Errorf("malformed go test JSON event %q: %w", string(trimmed), err)
			break
		}
		if ev.Action == "" {
			parseErr = fmt.Errorf("go test JSON event missing Action: %q", string(trimmed))
			break
		}
		eventCount++

		switch ev.Action {
		case "build-output":
			buildOutput.WriteString(ev.Output)
		case "build-fail":
			target := ev.ImportPath
			if target == "" {
				target = ev.Package
			}
			if target == "" {
				target = "<unknown>"
			}
			buildFailures = append(buildFailures, target)
		case "start":
			if ev.Package == "" {
				parseErr = fmt.Errorf("start event missing Package: %q", string(trimmed))
				break
			}
			activePkgs[ev.Package]++
		case "run":
			if ev.Package == "" || ev.Test == "" {
				parseErr = fmt.Errorf("run event missing Package or Test: %q", string(trimmed))
				break
			}
			if activePkgs[ev.Package] == 0 {
				parseErr = fmt.Errorf("run without package start for %s.%s", ev.Package, ev.Test)
				break
			}
			activeTests[RequiredTest{Package: ev.Package, Test: ev.Test}]++
		case "output":
			if ev.Test == "" && ev.Package != "" {
				if strings.HasSuffix(ev.Output, "\t"+ev.Package+"\t[no test files]\n") {
					emptyPkgs[ev.Package] = true
				} else {
					out := pkgOutputs[ev.Package]
					if out == nil {
						out = &strings.Builder{}
						pkgOutputs[ev.Package] = out
					}
					out.WriteString(ev.Output)
				}
			} else if ev.Test != "" && ev.Package != "" {
				key := RequiredTest{Package: ev.Package, Test: ev.Test}
				out := testOutputs[key]
				if out == nil {
					out = &strings.Builder{}
					testOutputs[key] = out
				}
				out.WriteString(ev.Output)
			}
		case "pass":
			if ev.Test != "" {
				key := RequiredTest{Package: ev.Package, Test: ev.Test}
				if activeTests[key] == 0 {
					parseErr = fmt.Errorf("pass without run for %s.%s", ev.Package, ev.Test)
					break
				}
				decrement(activeTests, key)
				passedTests[key]++
				continue
			}
			if ev.Package == "" {
				parseErr = fmt.Errorf("package pass missing Package: %q", string(trimmed))
				break
			}
			if activePkgs[ev.Package] == 0 {
				parseErr = fmt.Errorf("package pass without start for %s", ev.Package)
				break
			}
			decrement(activePkgs, ev.Package)
			passedPkgs[ev.Package] = true
		case "fail":
			if ev.Test != "" {
				key := RequiredTest{Package: ev.Package, Test: ev.Test}
				decrement(activeTests, key)
				failedTests = append(failedTests, key)
				continue
			}
			decrement(activePkgs, ev.Package)
			failedPkgs = append(failedPkgs, ev.Package)
			if ev.FailedBuild != "" {
				buildFailures = append(buildFailures, ev.FailedBuild)
			}
		case "skip":
			if ev.Test != "" {
				key := RequiredTest{Package: ev.Package, Test: ev.Test}
				decrement(activeTests, key)
				skippedTests = append(skippedTests, key)
				continue
			}
			decrement(activePkgs, ev.Package)
			if !emptyPkgs[ev.Package] {
				skippedPkgs = append(skippedPkgs, ev.Package)
			}
		case "pause", "cont", "bench", "attr", "artifacts":
		default:
			parseErr = fmt.Errorf("unknown go test JSON action %q", ev.Action)
		}
		if parseErr != nil {
			break
		}
	}

	var problems []string
	if runErr != nil {
		problems = append(problems, fmt.Sprintf("process exited with error: %v", runErr))
	}
	if parseErr != nil {
		problems = append(problems, parseErr.Error())
	}
	if eventCount == 0 {
		problems = append(problems, "no go test JSON events produced")
	}
	if len(buildFailures) > 0 {
		problems = append(problems, fmt.Sprintf("build failures: %v", buildFailures))
	}
	if len(failedPkgs) > 0 {
		problems = append(problems, fmt.Sprintf("failed packages: %v", failedPkgs))
	}
	if len(failedTests) > 0 {
		problems = append(problems, fmt.Sprintf("failed tests: %v", failedTests))
	}
	if len(skippedTests) > 0 {
		problems = append(problems, fmt.Sprintf("skipped tests: %v", skippedTests))
	}
	if len(skippedPkgs) > 0 {
		problems = append(problems, fmt.Sprintf("skipped packages: %v", skippedPkgs))
	}
	if len(activePkgs) > 0 {
		keys := make([]string, 0, len(activePkgs))
		for pkg := range activePkgs {
			keys = append(keys, pkg)
		}
		slices.Sort(keys)
		problems = append(problems, fmt.Sprintf("unfinished packages: %v", keys))
	}
	if len(activeTests) > 0 {
		keys := make([]string, 0, len(activeTests))
		for test := range activeTests {
			keys = append(keys, test.Package+"."+test.Test)
		}
		slices.Sort(keys)
		problems = append(problems, fmt.Sprintf("unfinished tests: %v", keys))
	}
	if len(passedTests) == 0 && parseErr == nil && runErr == nil {
		problems = append(problems, "no tests passed")
	}
	for _, req := range required {
		if req.Package == "" || req.Test == "" {
			problems = append(problems, fmt.Sprintf("invalid required test %+v", req))
			continue
		}
		if count := passedTests[req]; count != 1 {
			problems = append(problems, fmt.Sprintf("required test %s.%s passed %d times, want 1", req.Package, req.Test, count))
			continue
		}
		if !passedPkgs[req.Package] {
			problems = append(problems, fmt.Sprintf("required package %s did not finish with pass", req.Package))
		}
	}
	if len(problems) == 0 {
		tests := slices.Collect(maps.Keys(passedTests))
		slices.SortFunc(tests, func(a, b RequiredTest) int {
			return cmp.Or(cmp.Compare(a.Package, b.Package), cmp.Compare(a.Test, b.Test))
		})
		executedPkgs := make(map[string]struct{}, len(passedPkgs))
		for _, test := range tests {
			if passedPkgs[test.Package] {
				executedPkgs[test.Package] = struct{}{}
			}
		}
		return GoTestResult{
			Packages: slices.Sorted(maps.Keys(executedPkgs)),
			Tests:    tests,
		}, nil
	}

	var b strings.Builder
	b.WriteString(strings.Join(problems, "; "))
	if buildText := strings.TrimSpace(buildOutput.String()); buildText != "" {
		b.WriteString("\nbuild output:\n")
		b.WriteString(buildText)
	}
	for _, fp := range failedPkgs {
		if out := pkgOutputs[fp]; out != nil {
			if text := strings.TrimSpace(out.String()); text != "" {
				b.WriteString("\nfailed package output (")
				b.WriteString(fp)
				b.WriteString("):\n")
				b.WriteString(text)
			}
		}
	}
	for _, ft := range failedTests {
		if out := testOutputs[ft]; out != nil {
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
