package profile

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	"gopkg.in/yaml.v2"
)

func DecodeConfig(data []byte) (map[string]any, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.SetStrict(true)
	var config map[string]any
	if err := dec.Decode(&config); err != nil || config == nil || dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected one YAML mapping with unique keys")
	}
	for key, value := range config {
		if key != "ListenOn" && strings.EqualFold(key, "ListenOn") {
			if _, found := config["ListenOn"]; found {
				return nil, errors.New("ambiguous ListenOn")
			}
			delete(config, key)
			config["ListenOn"] = value
		}
	}
	return config, nil
}

func PeerTargets(config map[string]any) (map[string]string, error) {
	var peers map[any]any
	for name, value := range config {
		switch strings.ToLower(name) {
		case "peer":
			return nil, errors.New("use Peers with a named RPC service")
		case "peers":
			if peers != nil {
				return nil, errors.New("ambiguous Peers section")
			}
			peers, _ = value.(map[any]any)
			if len(peers) == 0 {
				return nil, errors.New("expected a nonempty Peers mapping")
			}
		}
	}
	targets := make(map[string]string, len(peers))
	for key, value := range peers {
		name, _ := key.(string)
		owner := strings.ToLower(name)
		id := owner + "/" + owner
		if !ValidService(owner) || targets[id] != "" {
			return nil, fmt.Errorf("invalid or ambiguous Peers name %q", name)
		}
		fields, _ := value.(map[any]any)
		var addr string
		var timeout int
		for field, v := range fields {
			k, _ := field.(string)
			switch strings.ToLower(k) {
			case "target":
				addr, _ = v.(string)
			case "timeoutmillis":
				timeout, _ = v.(int)
			}
		}
		if len(fields) != 2 || addr == "" || timeout <= 0 {
			return nil, fmt.Errorf("Peers.%s requires only Target and TimeoutMillis, each exactly once", name)
		}
		if addr == config["ListenOn"] {
			return nil, fmt.Errorf("Peers.%s targets the caller listener", name)
		}
		targets[id] = addr
	}
	return targets, nil
}
