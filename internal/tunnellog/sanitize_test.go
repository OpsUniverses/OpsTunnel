package tunnellog

import (
	"encoding/json"
	"strings"
	"testing"
)

type encodedField string

func (encodedField) MarshalJSON() ([]byte, error) {
	return []byte(`{"accessToken":"custom-encoder-secret"}`), nil
}

func TestRecorderSanitizesNestedEncodingsAndEscapedCredentials(t *testing.T) {
	r, _, _, _ := openRecorder(t)
	raw := json.RawMessage(`{"nested":{"private_key":"raw-key-secret"},"result":"kept"}`)
	e := live("a", "error", "failed password=\"quoted\\\" secret-value\" ssh://user:part@remaining-secret@host")
	e.Fields = map[string]any{
		"raw":     raw,
		"custom":  encodedField("safe-looking"),
		"nested":  []map[string]any{{"AUTHORIZATION": "nested-auth-secret", "result": "kept"}},
		"keyText": "-----BEGIN OPENSSH PRIVATE KEY-----\nprivate-key-secret\n-----END OPENSSH PRIVATE KEY-----",
	}
	accepted := r.Accept(e)
	encoded, err := json.Marshal(accepted)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"raw-key-secret", "custom-encoder-secret", "nested-auth-secret", "private-key-secret", "secret-value", "remaining-secret"} {
		if strings.Contains(string(encoded), secret) {
			t.Fatalf("broadcast leaked %q: %s", secret, encoded)
		}
	}
	p := queryRecorder(t, r, "a", Query{})
	if p.Entries[0].Fields["raw"].(map[string]any)["result"] != "kept" {
		t.Fatalf("sanitization discarded unrelated structured data: %+v", p.Entries[0].Fields)
	}
}

func TestRecorderSnapshotsRawJSONAndPreservesNullFields(t *testing.T) {
	r, _, _, _ := openRecorder(t)
	raw := json.RawMessage(`{"state":"before"}`)
	var nilMap map[string]string
	var nilSlice []any
	e := live("a", "info", "snapshot")
	e.Fields = map[string]any{"raw": raw, "map": nilMap, "slice": nilSlice, "empty": []string{}}
	r.Accept(e)
	copy(raw, `{"state":"after!"}`)
	p := queryRecorder(t, r, "a", Query{})
	if p.Entries[0].Fields["raw"].(map[string]any)["state"] != "before" || p.Entries[0].Fields["map"] != nil || p.Entries[0].Fields["slice"] != nil || p.Entries[0].Fields["empty"] == nil {
		t.Fatalf("snapshot changed JSON shape or retained a mutable buffer: %+v", p.Entries[0].Fields)
	}
}
