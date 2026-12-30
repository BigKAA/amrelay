// Tests for the Alert type itself: the tracking key of a decorated alert
// (source fingerprint wins, undecorated alerts unchanged) and the JSON
// contract of the source fields (never decoded from or serialized into an
// Alertmanager payload).
package alertmanager

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
)

// TestAlertKeyAfterDecoration pins the key order after the labels merger has
// decorated an alert: the source fingerprint identifies the alert to the
// state tracker even when the override policy collapsed two Alertmanager
// alerts into one final label set and one relayed fingerprint.
func TestAlertKeyAfterDecoration(t *testing.T) {
	t.Parallel()

	t.Run("source fingerprint wins over the relayed one", func(t *testing.T) {
		t.Parallel()
		a := Alert{
			Labels:            map[string]string{"alertname": "A", "team": "ops"},
			Fingerprint:       "relayed-fp",
			SourceLabels:      map[string]string{"alertname": "A", "team": "billing"},
			SourceFingerprint: "source-fp",
		}
		if got := a.Key(); got != "source-fp" {
			t.Errorf("Key = %q, want the source fingerprint %q", got, "source-fp")
		}
	})

	t.Run("decorated alert without a source fingerprint keeps the relayed one", func(t *testing.T) {
		t.Parallel()
		a := Alert{Labels: map[string]string{"alertname": "A"}, Fingerprint: "relayed-fp", SourceLabels: map[string]string{"alertname": "A"}}
		if got := a.Key(); got != "relayed-fp" {
			t.Errorf("Key = %q, want the relayed fingerprint %q", got, "relayed-fp")
		}
	})

	t.Run("undecorated alert is unchanged", func(t *testing.T) {
		t.Parallel()
		a := Alert{Labels: map[string]string{"alertname": "A"}, Fingerprint: "am-fp"}
		if got := a.Key(); got != "am-fp" {
			t.Errorf("Key = %q, want the Alertmanager fingerprint %q", got, "am-fp")
		}
	})

	t.Run("fallback hashes the source labels when they are set", func(t *testing.T) {
		t.Parallel()
		hashOf := func(s string) string {
			sum := sha256.Sum256([]byte(s))
			return hex.EncodeToString(sum[:])
		}
		// A hand-made payload can carry source fields without fingerprints:
		// the Alertmanager identity wins in that corner too, so the fallback
		// hashes the source labels, not the final ones.
		a := Alert{
			Labels:            map[string]string{"alertname": "A", "team": "ops"},
			SourceLabels:      map[string]string{"alertname": "A"},
			SourceFingerprint: "",
		}
		want := hashOf("alertname=A")
		if got := a.Key(); got != want {
			t.Errorf("Key = %q, want the source label fallback %q", got, want)
		}
	})

	t.Run("fallback hashes the final labels for a bare alert", func(t *testing.T) {
		t.Parallel()
		hashOf := func(s string) string {
			sum := sha256.Sum256([]byte(s))
			return hex.EncodeToString(sum[:])
		}
		a := Alert{Labels: map[string]string{"alertname": "A", "team": "ops"}}
		want := hashOf("alertname=A" + keySeparator + "team=ops")
		if got := a.Key(); got != want {
			t.Errorf("Key = %q, want the label fallback %q", got, want)
		}
	})
}

// TestAlertSourceFieldsJSONContract pins the json:"-" contract of the source
// fields: they are never serialized into an Alertmanager-shaped payload and
// never decoded from one.
func TestAlertSourceFieldsJSONContract(t *testing.T) {
	t.Parallel()

	a := Alert{
		Labels:            map[string]string{"alertname": "A"},
		Fingerprint:       "relayed-fp",
		SourceLabels:      map[string]string{"alertname": "A", "team": "billing"},
		SourceFingerprint: "source-fp",
	}
	encoded, err := json.Marshal(a)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, leak := range []string{"sourceLabels", "source_labels", "sourceFingerprint", "source_fingerprint", "billing", "source-fp"} {
		if bytes.Contains(encoded, []byte(leak)) {
			t.Errorf("marshal output contains %q: %s", leak, encoded)
		}
	}

	var decoded Alert
	payload := `{"labels":{"alertname":"A"},"fingerprint":"fp","sourceLabels":{"secret":"value"},"sourceFingerprint":"source-fp"}`
	if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.SourceLabels != nil || decoded.SourceFingerprint != "" {
		t.Errorf("decoded source fields = %v / %q, want the zero values", decoded.SourceLabels, decoded.SourceFingerprint)
	}
}
