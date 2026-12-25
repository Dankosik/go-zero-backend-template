package event

import (
	"encoding/base64"
	"encoding/json/v2"
	"net/url"
	"strings"

	"example.com/backend/internal/platform/runtime/strict"
)

func attributes(header map[string][]string) (map[string]string, string, error) {
	h := make(map[string]string, len(header))
	var timeRaw string
	unsupported := false
	for name, values := range header {
		if name == "" || !printable(name) || strings.ContainsAny(name, " :") || len(values) != 1 || !printable(values[0]) {
			return nil, "", ErrInvalid
		}
		key := strings.ToLower(name)
		if _, exists := h[key]; exists {
			return nil, "", ErrInvalid
		}
		value := values[0]
		if key == "ce-time" {
			timeRaw = value
		}
		switch key {
		case "ce-specversion", "ce-id", "ce-source", "ce-type", "ce-subject", "ce-time", "ce-dataschema",
			"ce-datacontenttype", "ce-entityrevision", "ce-causationid":
			decoded, err := decodeAttribute(value)
			if err != nil {
				return nil, "", err
			}
			value = decoded
		case "content-type":
			if !equalFoldASCII(value, contentType) {
				unsupported = true
			}
		default:
			if strings.HasPrefix(key, "ce-") {
				unsupported = true
			}
		}
		h[key] = value
	}
	if unsupported {
		return nil, "", ErrUnsupported
	}
	for _, key := range []string{
		"ce-specversion", "ce-id", "ce-source", "ce-type", "ce-subject", "ce-time",
		"ce-dataschema", "ce-datacontenttype", "nats-msg-id",
	} {
		if h[key] == "" {
			return nil, "", ErrInvalid
		}
	}
	return h, timeRaw, nil
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func printable(s string) bool {
	for i := range len(s) {
		if s[i] < ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

func validAttribute(s string) bool {
	return s != "" && strict.CleanText(s)
}

func needsEscape(b byte) bool {
	return b < '!' || b > '~' || b == '"' || b == '%'
}

func encodeAttribute(s string) string {
	const hex = "0123456789ABCDEF"
	escapes := 0
	for i := range len(s) {
		if needsEscape(s[i]) {
			escapes++
		}
	}
	if escapes == 0 {
		return s
	}
	var encoded strings.Builder
	encoded.Grow(len(s) + 2*escapes)
	for i := range len(s) {
		b := s[i]
		if needsEscape(b) {
			encoded.WriteByte('%')
			encoded.WriteByte(hex[b>>4])
			encoded.WriteByte(hex[b&15])
		} else {
			encoded.WriteByte(b)
		}
	}
	return encoded.String()
}

func decodeAttribute(s string) (string, error) {
	if inner, quoted := strings.CutPrefix(s, `"`); quoted {
		inner, ok := strings.CutSuffix(inner, `"`)
		if !ok {
			return "", ErrInvalid
		}
		var unquoted strings.Builder
		for i := 0; i < len(inner); i++ {
			switch inner[i] {
			case '\\':
				i++
				if i == len(inner) {
					return "", ErrInvalid
				}
			case '"':
				return "", ErrInvalid
			}
			unquoted.WriteByte(inner[i])
		}
		s = unquoted.String()
	} else if strings.ContainsAny(s, ` "`) {
		return "", ErrInvalid
	}
	value, err := url.PathUnescape(s)
	if err != nil || !strict.CleanText(value) {
		return "", ErrInvalid
	}
	return value, nil
}

func MarshalHeader(header map[string][]string) ([]byte, error) {
	if header == nil {
		return json.Marshal(nil)
	}
	wire := make(map[string][][]byte, len(header))
	for name, values := range header {
		var raw [][]byte
		if values != nil {
			raw = make([][]byte, len(values))
			for i, value := range values {
				raw[i] = []byte(value)
			}
		}
		wire[base64.StdEncoding.EncodeToString([]byte(name))] = raw
	}
	return json.Marshal(wire, json.Deterministic(true), json.FormatNilSliceAsNull(true), json.FormatNilMapAsNull(true))
}

func UnmarshalHeader(raw []byte) (map[string][]string, error) {
	var wire map[string][][]byte
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, ErrInvalid
	}
	if wire == nil {
		return nil, nil //nolint:nilnil // JSON null decodes to nil header map
	}
	header := make(map[string][]string, len(wire))
	for key, bytes := range wire {
		name, err := base64.StdEncoding.DecodeString(key)
		if err != nil || base64.StdEncoding.EncodeToString(name) != key {
			return nil, ErrInvalid
		}
		var values []string
		if bytes != nil {
			values = make([]string, len(bytes))
			for i, value := range bytes {
				if value == nil {
					return nil, ErrInvalid
				}
				values[i] = string(value)
			}
		}
		header[string(name)] = values
	}
	return header, nil
}
