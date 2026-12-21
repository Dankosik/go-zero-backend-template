package profile

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/token"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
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

var validName = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")

var commandName = regexp.MustCompile("^[a-z][a-z0-9]*(-[a-z0-9]+)*$")

func ValidCommand(name string) bool {
	return commandName.MatchString(name) && name != "internal" && name != "vendor" && name != "testdata"
}

type WorkerCase struct {
	Kind     string   `json:"kind"`
	Mode     string   `json:"mode,omitempty"`
	Role     string   `json:"role,omitempty"`
	Once     bool     `json:"once,omitzero"`
	Features []string `json:"features,omitempty"`
}

func WorkerCasePath(owner, command string) string {
	return "services/" + owner + "/smoke/" + command + "/case.json"
}

func LoadWorkerCase(owner, command string) (WorkerCase, error) {
	file := WorkerCasePath(owner, command)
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
	if c.Kind != "worker" {
		return WorkerCase{}, fmt.Errorf("%s: expected worker kind", file)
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
		for i, key := range c.Features {
			if slices.Contains(c.Features[:i], key) || key != "jobs" && key != "outbox" && key != "inbox" {
				return WorkerCase{}, fmt.Errorf("%s: invalid worker feature %q", file, key)
			}
		}
		if c.Once && (slices.Contains(c.Features, "jobs") || slices.Contains(c.Features, "outbox")) {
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

func EffectiveDatabase(name string) (Database, error) {
	if !ValidService(name) {
		return Database{}, errors.New("invalid database owner")
	}
	file := "services/" + name + "/postgres.json"
	info, err := os.Lstat(file)
	if errors.Is(err, os.ErrNotExist) {
		return Database{Roles: []string{"app"}}, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return Database{}, fmt.Errorf("%s: expected a regular file", file)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return Database{}, err
	}
	var db Database
	if json.Unmarshal(data, &db, json.RejectUnknownMembers(true)) != nil || !db.Valid() {
		return Database{}, fmt.Errorf("%s: invalid database roles or River policy", file)
	}
	return db, nil
}

func ValidService(name string) bool {
	return validName.MatchString(name) && !token.IsKeyword(name) && name != "internal" && name != "vendor" && name != "testdata"
}
