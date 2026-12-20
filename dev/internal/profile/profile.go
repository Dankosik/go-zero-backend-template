package profile

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/token"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
)

type Service struct {
	Name      string            `json:"name"`
	Kind      string            `json:"kind"`
	Client    string            `json:"rpcClient,omitempty"`
	Generated map[string]string `json:"generated,omitempty"`
	Scaffolds []string          `json:"scaffolds,omitempty"`
}

var validName = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")

func validService(name string) bool {
	return validName.MatchString(name) && !token.IsKeyword(name) && name != "internal" && name != "vendor" && name != "testdata"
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
	case parts[0] == "api" && parts[1] == "proto" && strings.HasSuffix(last, ".proto"):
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
