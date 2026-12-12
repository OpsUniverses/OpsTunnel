package tunnellog

import (
	"bytes"
	"encoding"
	"encoding/json"
	"reflect"
	"regexp"
	"time"
)

const redacted = "[REDACTED]"

var (
	privateKeyText = regexp.MustCompile(`(?s)-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----.*?-----END (?:[A-Z0-9]+ )*PRIVATE KEY-----`)
	credentialText = regexp.MustCompile(`(?i)\b(password|passwd|passphrase|private[_ -]?key|api[_ -]?key|access[_ -]?token|refresh[_ -]?token|token|secret|username|user|authorization)\s*[:=]\s*(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s,;]+)`)
	bearerText     = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+`)
	urlUserText    = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)[^\s/]*@`)
)

func sanitizeText(text string) string {
	text = privateKeyText.ReplaceAllString(text, redacted)
	text = urlUserText.ReplaceAllString(text, "${1}"+redacted+"@")
	text = bearerText.ReplaceAllString(text, "Bearer "+redacted)
	return credentialText.ReplaceAllString(text, "${1}="+redacted)
}

func secretKey(key string) bool {
	var local [128]byte
	normalized := local[:0]
	if len(key) > len(local) {
		normalized = make([]byte, 0, len(key))
	}
	for _, c := range key {
		switch {
		case c >= 'A' && c <= 'Z':
			normalized = append(normalized, byte(c+('a'-'A')))
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			normalized = append(normalized, byte(c))
		}
	}
	for _, secret := range []string{"password", "passwd", "passphrase", "privatekey", "token", "secret", "credential", "authorization", "apikey", "accesskey", "cookie", "username"} {
		if bytes.Contains(normalized, []byte(secret)) {
			return true
		}
	}
	return bytes.Equal(normalized, []byte("user")) || bytes.Equal(normalized, []byte("auth")) ||
		bytes.Equal(normalized, []byte("socks5auth")) || bytes.Equal(normalized, []byte("socksauth"))
}

// Sanitization is copy-on-write for the broadcast event. The queued event gets
// a separate deep snapshot so mutations after Accept cannot change disk data.
func sanitizeFields(fields map[string]any) map[string]any {
	if fields == nil {
		return nil
	}
	clean, _ := sanitizeValue(fields, 0)
	return clean.(map[string]any)
}

func sanitizeValue(value any, depth int) (any, bool) {
	if depth >= 32 {
		return redacted, true
	}
	switch value := value.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number, time.Time:
		return value, false
	case string:
		clean := sanitizeText(value)
		return clean, clean != value
	case error:
		return sanitizeText(value.Error()), true
	case json.RawMessage:
		if value == nil {
			return value, false
		}
		var decoded any
		if json.Unmarshal(value, &decoded) != nil {
			return redacted, true
		}
		clean, changed := sanitizeValue(decoded, depth+1)
		if changed {
			return clean, true
		}
		return value, false
	case []byte:
		return value, false
	case map[string]any:
		var clean map[string]any
		for key, item := range value {
			var next any
			var changed bool
			if secretKey(key) {
				next = redacted
				text, ok := item.(string)
				changed = !ok || text != redacted
			} else {
				next, changed = sanitizeValue(item, depth+1)
			}
			if changed && clean == nil {
				clean = make(map[string]any, len(value))
				for k, v := range value {
					clean[k] = v
				}
			}
			if clean != nil {
				clean[key] = next
			}
		}
		if clean != nil {
			return clean, true
		}
		return value, false
	case map[string]string:
		var clean map[string]string
		for key, item := range value {
			next := item
			if secretKey(key) {
				next = redacted
			} else {
				next = sanitizeText(item)
			}
			if next != item && clean == nil {
				clean = make(map[string]string, len(value))
				for k, v := range value {
					clean[k] = v
				}
			}
			if clean != nil {
				clean[key] = next
			}
		}
		if clean != nil {
			return clean, true
		}
		return value, false
	case []any:
		var clean []any
		for i, item := range value {
			next, changed := sanitizeValue(item, depth+1)
			if changed && clean == nil {
				clean = append([]any(nil), value...)
			}
			if clean != nil {
				clean[i] = next
			}
		}
		if clean != nil {
			return clean, true
		}
		return value, false
	case []string:
		var clean []string
		for i, item := range value {
			next := sanitizeText(item)
			if next != item && clean == nil {
				clean = append([]string(nil), value...)
			}
			if clean != nil {
				clean[i] = next
			}
		}
		if clean != nil {
			return clean, true
		}
		return value, false
	}

	if _, ok := value.(json.Marshaler); ok {
		return redacted, true
	}
	if _, ok := value.(encoding.TextMarshaler); ok {
		return redacted, true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.String:
		clean := sanitizeText(v.String())
		if clean != v.String() {
			return clean, true
		}
		return value, false
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		return value, false
	default:
		// Unknown objects may have custom JSON encoders or mutable private data.
		return redacted, true
	}
}

func snapshotFields(fields map[string]any) map[string]any {
	if fields == nil {
		return nil
	}
	copy := make(map[string]any, len(fields))
	for key, value := range fields {
		copy[key] = snapshotValue(value)
	}
	return copy
}

func snapshotValue(value any) any {
	switch value := value.(type) {
	case map[string]any:
		return snapshotFields(value)
	case map[string]string:
		if value == nil {
			return value
		}
		copy := make(map[string]string, len(value))
		for key, item := range value {
			copy[key] = item
		}
		return copy
	case []any:
		if value == nil {
			return value
		}
		copy := make([]any, len(value))
		for i, item := range value {
			copy[i] = snapshotValue(item)
		}
		return copy
	case []string:
		if len(value) == 0 {
			return value
		}
		return append([]string(nil), value...)
	case json.RawMessage:
		return json.RawMessage(bytes.Clone(value))
	case []byte:
		return bytes.Clone(value)
	case nil:
		return nil
	}
	return value
}
