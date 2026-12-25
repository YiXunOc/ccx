package common

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
)

var diagnosticCredentialPattern = regexp.MustCompile(`(?i)(?:\bbearer\s+[^\s"',;]+|\b(?:api[-_ ]?key|access[-_ ]?token|password|client[-_ ]?secret|authorization|cookie)\s*[=:]\s*[^\s"',;&]+|https?://[^/@\s"']+:[^/@\s"']+@|[?&](?:key|api[_-]?key|token|signature|sig)=[^&\s"']+)`)

func diagnosticSensitiveField(key string) bool {
	key = strings.ToLower(strings.NewReplacer("-", "", "_", "", " ", "").Replace(key))
	switch key {
	case "key", "apikey", "apisecret", "xapikey", "xgoogapikey", "token", "accesstoken", "refreshtoken", "idtoken", "password", "passwd", "secret", "clientsecret", "authorization", "proxyauthorization", "cookie", "setcookie", "credential", "credentials", "secwebsocketprotocol", "encryptedcontent":
		return true
	}
	return false
}

// Preserve array order and
// exact numeric values, and never pass malformed input through as free text.
func (r *failedRequest) cleanJSON(body []byte, extra string) (json.RawMessage, string) {
	if !json.Valid(body) {
		return nil, "non_json_omitted"
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if decoder.Decode(&value) != nil {
		return nil, "non_json_omitted"
	}
	var scrub func(any) any
	scrub = func(v any) any {
		switch x := v.(type) {
		case string:
			if strings.HasPrefix(strings.ToLower(x), "data:") && strings.Contains(x, ";base64,") {
				return "[binary omitted]"
			}
			return r.clean(x, extra)
		case []any:
			for i := range x {
				x[i] = scrub(x[i])
			}
		case map[string]any:
			out := make(map[string]any, len(x))
			for k, v := range x {
				key := r.clean(k, extra)
				if diagnosticSensitiveField(k) {
					out[key] = "[redacted]"
				} else if diagnosticBinaryField(k, x) {
					out[key] = "[binary omitted]"
				} else {
					out[key] = scrub(v)
				}
			}
			return out
		}
		return v
	}
	result, err := json.Marshal(scrub(value))
	if err != nil {
		return nil, "encode_failed"
	}
	return result, "captured"
}

// Some protocols carry binary data as plain base64 instead of a data URI.
func diagnosticBinaryField(key string, object map[string]any) bool {
	switch strings.ToLower(key) {
	case "b64_json":
		return true
	case "data":
		_, mime := object["mimeType"]
		_, media := object["media_type"]
		typ, _ := object["type"].(string)
		return mime || media || typ == "base64"
	}
	return false
}
