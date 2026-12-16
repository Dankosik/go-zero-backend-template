package profile

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/token"
	"os"
	"regexp"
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
