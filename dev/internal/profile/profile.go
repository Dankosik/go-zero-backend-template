package profile

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/token"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strings"
)

func ConfigureGo(cmd *exec.Cmd) {
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOEXPERIMENT=")
}

type GoTarget struct {
	OS, Arch string
	cgo      string
}

func NativeGo() GoTarget { return GoTarget{runtime.GOOS, runtime.GOARCH, ""} }

func LinuxAMD64() GoTarget { return GoTarget{"linux", "amd64", "0"} }

func (t GoTarget) Command(action string, args ...string) *exec.Cmd {
	flags := []string{action, "-mod=readonly", "-buildvcs=false", "-pgo=off"}
	cmd := exec.Command("go", append(flags, args...)...)
	cmd.Stderr = os.Stderr
	ConfigureGo(cmd)
	cmd.Env = append(cmd.Env, "GOOS="+t.OS, "GOARCH="+t.Arch, "GOAMD64=v1", "CGO_ENABLED="+t.cgo)
	return cmd
}

type Service struct {
	Name      string            `json:"name"`
	Kind      string            `json:"kind"`
	Client    string            `json:"rpcClient,omitempty"`
	Features  []string          `json:"features,omitempty"`
	Generated map[string]string `json:"generated,omitempty"`
	Scaffolds []string          `json:"scaffolds,omitempty"`
}

var validName = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")

var commandName = regexp.MustCompile("^[a-z][a-z0-9]*(-[a-z0-9]+)*$")

func ValidCommand(name string) bool {
	return commandName.MatchString(name) && name != "internal" && name != "vendor" && name != "testdata"
}

func (s Service) Has(feature string) bool {
	return slices.Contains(s.Features, feature)
}

type WorkerCase struct {
	Kind     string   `json:"kind"`
	Mode     string   `json:"mode,omitempty"`
	Role     string   `json:"role,omitempty"`
	Once     bool     `json:"once,omitzero"`
	Features []string `json:"features,omitempty"`
}

func (s Service) WorkerCasePath(command string) string {
	return "services/" + s.Name + "/smoke/" + command + "/case.json"
}

func (s Service) LoadWorkerCase(command string) (WorkerCase, error) {
	file := s.WorkerCasePath(command)
	info, err := os.Lstat(file)
	if err != nil || !info.Mode().IsRegular() {
		return WorkerCase{}, fmt.Errorf("%s: expected a regular file", file)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return WorkerCase{}, err
	}
	var c WorkerCase
	if err := json.Unmarshal(data, &c, json.RejectUnknownMembers(true)); err != nil {
		return WorkerCase{}, fmt.Errorf("%s: %w", file, err)
	}
	if c.Kind != "worker" || command == s.Name && !slices.Equal(s.Features, c.Features) {
		return WorkerCase{}, fmt.Errorf("%s: expected worker kind and matching service features", file)
	}
	switch c.Mode {
	case "", "ticker":
		if c.Role != "" || c.Once || len(c.Features) != 0 {
			return WorkerCase{}, fmt.Errorf("%s: ticker workers cannot select durable options", file)
		}
		c.Mode = "ticker"
	case "durable":
		if c.Role != "worker" {
			return WorkerCase{}, fmt.Errorf("%s: durable workers require worker role", file)
		}
		worker := Service{Name: s.Name, Kind: "worker", Features: c.Features}
		if err := worker.Validate(); err != nil {
			return WorkerCase{}, fmt.Errorf("%s: %w", file, err)
		}
		if c.Once && (worker.Has("jobs") || worker.Has("outbox")) {
			return WorkerCase{}, fmt.Errorf("%s: jobs and publication require long-running workers", file)
		}
	default:
		return WorkerCase{}, fmt.Errorf("%s: expected ticker or durable mode", file)
	}
	return c, nil
}

type Database struct {
	Roles []string `json:"roles"`
	River bool     `json:"river"`
}

func (db Database) Valid() bool {
	return slices.Equal(db.Roles, []string{"worker"}) || slices.Equal(db.Roles, []string{"app", "worker"}) ||
		!db.River && slices.Equal(db.Roles, []string{"app"})
}

func LoadDatabase(name string) (Database, []byte, error) {
	if !validService(name) {
		return Database{}, nil, errors.New("invalid database owner")
	}
	file := "services/" + name + "/postgres.json"
	info, err := os.Lstat(file)
	if errors.Is(err, os.ErrNotExist) {
		return Database{}, nil, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return Database{}, nil, fmt.Errorf("%s: expected a regular file", file)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return Database{}, nil, err
	}
	var db Database
	if json.Unmarshal(data, &db, json.RejectUnknownMembers(true)) != nil || !db.Valid() {
		return Database{}, nil, fmt.Errorf("%s: invalid database roles or River policy", file)
	}
	return db, data, nil
}

func EffectiveDatabase(name string) (Database, error) {
	db, data, err := LoadDatabase(name)
	if err == nil && data == nil {
		db.Roles = []string{"app"}
	}
	return db, err
}

func validService(name string) bool {
	return validName.MatchString(name) && !token.IsKeyword(name) && name != "internal" && name != "vendor" && name != "testdata"
}

var eventPath = regexp.MustCompile(`^api/events/([^/]+)/events/(v[1-9][0-9]*)/[a-z][a-z0-9_]*\.proto$`)

func EventSource(path string) (owner, version string, err error) {
	match := eventPath.FindStringSubmatch(path)
	if match == nil || !validService(match[1]) {
		return "", "", fmt.Errorf("invalid event source %q, expected api/events/NAME/events/vN/event_name.proto", path)
	}
	return match[1], match[2], nil
}

func (s Service) Validate() error {
	if !validService(s.Name) {
		return fmt.Errorf("invalid service name %q", s.Name)
	}
	if s.Kind != "api" && s.Kind != "rpc" && s.Kind != "worker" {
		return errors.New("expected api, rpc or worker")
	}
	if s.Client != "" && (s.Kind != "api" || s.Client == s.Name || !validService(s.Client)) {
		return errors.New("only APIs can select a distinct RPC peer")
	}
	if s.Kind == "worker" && s.Has("jobs") && s.Has("outbox") && !s.Has("inbox") {
		return errors.New("local jobs and publication require separate commands, select --jobs and add a relay with --outbox")
	}
	for i, feature := range s.Features {
		if slices.Contains(s.Features[:i], feature) {
			return fmt.Errorf("duplicate service feature %q", feature)
		}
		switch feature {
		case "jobs", "outbox":
		case "idempotency":
			if s.Kind != "api" {
				return errors.New("request idempotency requires an API")
			}
		case "inbox":
			if s.Kind != "worker" {
				return errors.New("Inbox requires a worker")
			}
		default:
			return errors.New("expected --jobs, --outbox, --inbox or --idempotency")
		}
	}
	return nil
}

type Owners map[string]bool

func (owners Owners) Observe(parts []string, regular bool) {
	if len(parts) < 3 {
		return
	}
	command := parts[0] == "services" && parts[2] == "cmd"
	if !command && slices.Contains(parts, "testdata") {
		return
	}
	last := parts[len(parts)-1]
	var name string
	switch {
	case parts[0] == "services" && (command || strings.EqualFold(parts[2], "service.profile") || parts[2] == "smoke" || parts[2] == "migrations" || strings.HasSuffix(last, ".go")):
		name = parts[1]
	case parts[0] == "api" && parts[1] == "http" && strings.HasSuffix(last, ".api"):
		name = strings.TrimSuffix(strings.Join(parts[2:], "/"), ".api")
	case parts[0] == "api" && (parts[1] == "proto" || parts[1] == "events") && strings.HasSuffix(last, ".proto"):
		name = parts[2]
	default:
		return
	}
	present := regular && len(parts) == 3 && parts[0] == "services" && parts[2] == "service.profile"
	owners[name] = owners[name] || present
}

func (owners Owners) Names() ([]string, error) {
	names := slices.Sorted(maps.Keys(owners))
	for _, name := range names {
		if !owners[name] {
			return nil, fmt.Errorf("services/%s/service.profile: missing profile", name)
		}
	}
	return names, nil
}

func Load(name string) (Service, []byte, error) {
	var s Service
	if !validService(name) {
		return s, nil, fmt.Errorf("invalid profile directory %q", name)
	}
	data, err := os.ReadFile("services/" + name + "/service.profile")
	if err != nil {
		return s, nil, err
	}
	if err := json.Unmarshal(data, &s, json.RejectUnknownMembers(true)); err != nil {
		return Service{}, nil, err
	}
	if s.Name != name {
		return Service{}, nil, errors.New("profile path mismatch")
	}
	if err := s.Validate(); err != nil {
		return Service{}, nil, err
	}
	return s, data, nil
}
